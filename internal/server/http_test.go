package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lwbio/kit/aip/pagination"

	"go.einride.tech/aip/filtering"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/idem"
	"github.com/lwbio/kit/project"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type watchRepo struct {
	biz.TodoRepo
	empty bool
}

func (r *watchRepo) ListTodos(context.Context, ...biz.ListOption) ([]*biz.Todo, *pagination.Cursor, error) {
	if r.empty {
		return nil, nil, nil
	}
	return []*biz.Todo{{ID: uuid.New(), Title: "snapshot", CreatedAt: time.Now(), UpdatedAt: time.Now()}}, nil, nil
}

type watchEvents struct {
	biz.TodoEvents
	subscription *httpSubscription
}

func (e *watchEvents) Subscribe(*v1.ProjectName, filtering.Filter) (biz.TodoSubscription, error) {
	return e.subscription, nil
}

type httpSubscription struct {
	closed chan struct{}
	done   chan struct{}
	events chan *biz.TodoEvent
}

func (s *httpSubscription) Recv(ctx context.Context) (*biz.TodoEvent, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case event := <-s.events:
		return event, nil
	}
}
func (s *httpSubscription) Done() <-chan struct{} { return s.done }
func (s *httpSubscription) Err() error            { return nil }
func (s *httpSubscription) Close()                { close(s.closed) }

func TestHTTPWatchRouteAndDisconnect(t *testing.T) {
	for _, empty := range []bool{false, true} {
		name := "snapshot"
		if empty {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			sub := &httpSubscription{closed: make(chan struct{}), done: make(chan struct{}), events: make(chan *biz.TodoEvent, 1)}
			uc := biz.NewUsecase(&watchRepo{empty: empty}, &watchEvents{subscription: sub}, nil, nil, nil, slog.Default())
			server := NewHTTPServer(&conf.Server{Http: &conf.Server_HTTP{Timeout: durationpb.New(20 * time.Millisecond)}}, service.NewTodoService(uc), nil, nil, &data.Data{})
			ts := httptest.NewServer(server)
			defer ts.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/projects/default/todos:watch", nil)
			if err != nil {
				t.Fatal(err)
			}
			client := &http.Client{Timeout: 3 * time.Second}
			response, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK || !strings.Contains(response.Header.Get("Content-Type"), "text/event-stream") {
				t.Fatalf("Watch route returned %s (%s)", response.Status, response.Header.Get("Content-Type"))
			}
			// For an empty snapshot, the connection must open before any live event.
			if empty {
				sub.events <- &biz.TodoEvent{ID: "live-after-connect", Action: "created", Time: time.Now(), After: &biz.Todo{Project: "default", ID: uuid.New(), Title: "live", Status: biz.TodoStatusActive}}
			}
			reader := bufio.NewReader(response.Body)
			line, err := reader.ReadString('\n')
			if err != nil || line != "event: message\n" {
				t.Fatalf("SSE snapshot: %q %v", line, err)
			}
			if empty {
				line, err := reader.ReadString('\n')
				if err != nil || !strings.Contains(line, "live-after-connect") {
					t.Fatalf("first SSE event must be the live event: %q %v", line, err)
				}
			}
			// Streaming must survive the configured unary request timeout.
			select {
			case <-sub.closed:
				t.Fatal("unary timeout canceled Watch")
			case <-time.After(100 * time.Millisecond):
			}
			cancel()
			select {
			case <-sub.closed:
			case <-time.After(time.Second):
				t.Fatal("HTTP disconnect leaked the Watch subscription")
			}
		})
	}
}

type mcpBackend struct {
	v1.UnimplementedTodoServiceServer
	canceled chan struct{}
}

func (s *mcpBackend) GetTodo(ctx context.Context, req *v1.GetTodoRequest) (*v1.Todo, error) {
	if req.Name == "projects/default/todos/00000000-0000-4000-8000-000000000002" {
		<-ctx.Done()
		close(s.canceled)
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return nil, status.Error(codes.NotFound, "todo does not exist")
}

func TestMCPDisabled(t *testing.T) {
	cfg := &conf.Server{Http: &conf.Server_HTTP{}}
	handler, cleanup, err := NewMCPServer(cfg, project.NewIdentity("test"))
	t.Cleanup(cleanup)
	if err != nil || handler != nil {
		t.Fatalf("disabled MCP: %v %v", handler, err)
	}
	recorder := httptest.NewRecorder()
	NewHTTPServer(cfg, nil, handler, nil, &data.Data{}).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/mcp", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("disabled endpoint status: %d", recorder.Code)
	}
}

func TestMCPToolsAndUpstreamErrors(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldTP, oldProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer func() {
		provider.Shutdown(context.Background())
		otel.SetTracerProvider(oldTP)
		otel.SetTextMapPropagator(oldProp)
	}()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	backend := &mcpBackend{canceled: make(chan struct{})}
	grpcServer := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	v1.RegisterTodoServiceServer(grpcServer, backend)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	cfg := &conf.Server{Http: &conf.Server_HTTP{Timeout: durationpb.New(time.Millisecond)}, Mcp: &conf.Server_MCP{Enabled: true, GrpcTarget: listener.Addr().String(), Timeout: durationpb.New(100 * time.Millisecond)}}
	handler, cleanup, err := NewMCPServer(cfg, project.NewIdentity("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	httpServer := httptest.NewServer(NewHTTPServer(cfg, nil, handler, nil, &data.Data{}))
	t.Cleanup(httpServer.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: httpServer.URL + "/mcp", DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	tools, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"TodoService_CreateTodo": false, "TodoService_GetTodo": true, "TodoService_ListTodos": true, "TodoService_UpdateTodo": false, "TodoService_DeleteTodo": false}
	if len(tools.Tools) != len(want) {
		t.Fatalf("got %d tools, want 5", len(tools.Tools))
	}
	for _, tool := range tools.Tools {
		if tool.Name == "TodoService_CreateTodo" || tool.Name == "TodoService_UpdateTodo" {
			raw, err := json.Marshal(tool.InputSchema)
			if err != nil {
				t.Fatal(err)
			}
			var schema map[string]any
			if err := json.Unmarshal(raw, &schema); err != nil {
				t.Fatal(err)
			}
			fields := schema["properties"].(map[string]any)["todo"].(map[string]any)["properties"].(map[string]any)
			title := fields["title"].(map[string]any)
			content := fields["content"].(map[string]any)
			if tool.Name == "TodoService_CreateTodo" {
				if title["maxLength"] != float64(20) || content["maxLength"] != float64(200) {
					t.Fatal("create schema lost predefined constraints")
				}
			} else {
				if title["maxLength"] != nil || title["pattern"] != nil || content["maxLength"] != nil {
					t.Fatal("update schema validates unselected values")
				}
				if fields["name"].(map[string]any)["pattern"] != nil {
					t.Fatal("update schema has an undeclared identifier constraint")
				}
			}
		}
		readonly, ok := want[tool.Name]
		if !ok {
			t.Fatalf("unexpected tool %s", tool.Name)
		}
		if readonly && (tool.Annotations == nil || !tool.Annotations.ReadOnlyHint) {
			t.Fatalf("missing read-only hint: %s", tool.Name)
		}
		if tool.Name == "TodoService_DeleteTodo" && (tool.Annotations == nil || tool.Annotations.DestructiveHint == nil || !*tool.Annotations.DestructiveHint) {
			t.Fatal("missing delete hint")
		}
	}
	for _, id := range []string{"projects/default/todos/00000000-0000-4000-8000-000000000001", "projects/default/todos/00000000-0000-4000-8000-000000000002"} {
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_GetTodo", Arguments: map[string]any{"name": id}})
		if err != nil || !result.IsError {
			t.Fatalf("upstream %s not returned as tool error: %+v %v", id, result, err)
		}
	}
	if _, err := session.ListTools(ctx, nil); err != nil {
		t.Fatalf("timeout broke the MCP session: %v", err)
	}

	// Both tool failures must retain a single trace across HTTP -> tool -> gRPC client -> server.
	spans := recorder.Ended()
	verified := false
	for _, tool := range spans {
		if tool.Name() != "mcp.tool" {
			continue
		}
		kinds := map[trace.SpanKind]int{}
		for _, span := range spans {
			if span.SpanContext().TraceID() == tool.SpanContext().TraceID() {
				kinds[span.SpanKind()]++
			}
		}
		if kinds[trace.SpanKindServer] >= 2 && kinds[trace.SpanKindClient] >= 1 {
			verified = true
		}
	}
	if !verified {
		t.Fatal("MCP HTTP and gRPC spans do not share a trace")
	}
	select {
	case <-backend.canceled:
	case <-ctx.Done():
		t.Fatal("tool deadline did not cancel upstream gRPC")
	}
}

type readyCheckFunc func(context.Context) error

func (f readyCheckFunc) Ready(ctx context.Context) error { return f(ctx) }

func TestHealthAndHTTPTracing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldTP, oldProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer func() {
		provider.Shutdown(context.Background())
		otel.SetTracerProvider(oldTP)
		otel.SetTextMapPropagator(oldProp)
	}()
	ready := true
	srv := NewHTTPServer(&conf.Server{Http: &conf.Server_HTTP{}}, nil, nil, readyCheckFunc(func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("readiness has no timeout")
		}
		if !ready {
			return errors.New("database unavailable")
		}
		return nil
	}), &data.Data{})
	for _, tc := range []struct {
		path  string
		ready bool
		code  int
	}{{"/healthz", false, 200}, {"/readyz", false, 503}, {"/readyz", true, 200}, {"/metrics", true, 200}} {
		ready = tc.ready
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest("GET", tc.path, nil))
		if rec.Code != tc.code {
			t.Fatalf("%s: got %d", tc.path, rec.Code)
		}
	}
	srv.HandleFunc("/trace-test", func(w http.ResponseWriter, r *http.Request) {
		if !trace.SpanFromContext(r.Context()).IsRecording() {
			t.Error("HTTP span not recording")
		}
		if trace.SpanContextFromContext(r.Context()).TraceID().String() != "0123456789abcdef0123456789abcdef" {
			t.Error("traceparent not propagated")
		}
		w.WriteHeader(204)
	})
	req := httptest.NewRequest("GET", "/trace-test", nil)
	req.Header.Set("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
	srv.ServeHTTP(httptest.NewRecorder(), req)
	if len(recorder.Ended()) != 1 {
		t.Fatalf("unexpected span count: %d", len(recorder.Ended()))
	}
}

func TestWriteRequestIdentity(t *testing.T) {
	request := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "task"}, RequestId: uuid.NewString()}
	first, err := idem.Fingerprint(request)
	if err != nil || len(first) != 64 {
		t.Fatalf("fingerprint: %s %v", first, err)
	}
	clone := proto.Clone(request).(*v1.CreateTodoRequest)
	second, err := idem.Fingerprint(clone)
	if err != nil || first != second {
		t.Fatal("identical messages differ")
	}
	clone.RequestId = uuid.NewString()
	changed, _ := idem.Fingerprint(clone)
	if changed == first {
		t.Fatal("request_id excluded from complete message")
	}
	clone = proto.Clone(request).(*v1.CreateTodoRequest)
	clone.Todo.Title = "different"
	changed, _ = idem.Fingerprint(clone)
	if changed == first {
		t.Fatal("payload change ignored")
	}
}

type recordingRequests struct {
	biz.TodoRepo
	options []idem.Request
	result  *biz.TodoChange
}

func (r *recordingRequests) ExecTx(_ context.Context, _ func(context.Context) error, opts ...idem.TxOption) error {
	var options idem.TxOptions
	for _, opt := range opts {
		opt(&options)
	}
	r.options = append(r.options, options.Request)
	if options.Result != nil {
		*options.Result.(*biz.Todo) = *r.result.After
	}
	return idem.ErrIdempotencyReplayed
}
func TestUpdateReplayBeforeRead(t *testing.T) {
	todo := &biz.Todo{Project: "default", ID: uuid.New(), Title: "saved", Status: biz.TodoStatusActive}
	records := &recordingRequests{result: &biz.TodoChange{After: todo}}
	// CRUD methods are deliberately absent: replay must precede reads of current state.
	svc := wrapTodo(service.NewTodoService(biz.NewUsecase(records, nil, nil, records, nil, slog.Default())), transactionalPolicy())
	id := uuid.NewString()
	for _, paths := range [][]string{{"title", "completed", "title"}, {"title", "completed", "title"}} {
		result, err := svc.UpdateTodo(context.Background(), &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: "projects/default/todos/" + todo.ID.String(), Title: "saved"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}, RequestId: id})
		if err != nil || result.Name != "projects/default/todos/"+todo.ID.String() {
			t.Fatalf("replay: %v %v", result, err)
		}
	}
	if records.options[0].Fingerprint != records.options[1].Fingerprint {
		t.Fatal("identical requests conflict")
	}
}

type testTransaction struct{}

func (testTransaction) ExecTx(ctx context.Context, fn func(context.Context) error, _ ...idem.TxOption) error {
	return fn(ctx)
}

func transactionalPolicy() middleware.Middleware {
	return idem.Server(nil, idem.WithTransactionalOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo))
}

func TestSQLBypass(t *testing.T) {
	records := &recordingRequests{result: &biz.TodoChange{After: &biz.Todo{Project: "default", ID: uuid.New(), Title: "saved"}}}
	policy := transactionalPolicy()
	wrapped := wrapTodo(service.NewTodoService(biz.NewUsecase(records, nil, nil, records, nil, slog.Default())), policy)
	_, err := wrapped.CreateTodo(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "saved"}, RequestId: uuid.NewString()})
	if err != nil || records.options[0].Operation != v1.OperationTodoServiceCreateTodo {
		t.Fatalf("SQL bypass/operation: %v", err)
	}
}

type wrappedTodo struct {
	*service.TodoService
	policy middleware.Middleware
}

func wrapTodo(s *service.TodoService, p middleware.Middleware) *wrappedTodo {
	return &wrappedTodo{s, p}
}
func applyCommand[Req proto.Message, Resp proto.Message](ctx context.Context, req Req, next func(context.Context, Req) (Resp, error), p middleware.Middleware) (Resp, error) {
	var zero Resp
	var operation string
	switch any(req).(type) {
	case *v1.CreateTodoRequest:
		operation = v1.OperationTodoServiceCreateTodo
	case *v1.UpdateTodoRequest:
		operation = v1.OperationTodoServiceUpdateTodo
	case *v1.DeleteTodoRequest:
		operation = v1.OperationTodoServiceDeleteTodo
	}
	ctx = operationContext(ctx, operation)
	reply, err := p(func(ctx context.Context, req any) (any, error) { return next(ctx, req.(Req)) })(ctx, req)
	if err != nil {
		return zero, err
	}
	return reply.(Resp), nil
}
func (s *wrappedTodo) CreateTodo(ctx context.Context, req *v1.CreateTodoRequest) (*v1.Todo, error) {
	return applyCommand(ctx, req, s.TodoService.CreateTodo, s.policy)
}
func (s *wrappedTodo) UpdateTodo(ctx context.Context, req *v1.UpdateTodoRequest) (*v1.Todo, error) {
	return applyCommand(ctx, req, s.TodoService.UpdateTodo, s.policy)
}
func (s *wrappedTodo) DeleteTodo(ctx context.Context, req *v1.DeleteTodoRequest) (*emptypb.Empty, error) {
	return applyCommand(ctx, req, s.TodoService.DeleteTodo, s.policy)
}

type operationTransport struct {
	transport.Transporter
	operation string
}

func (t operationTransport) Operation() string { return t.operation }
func operationContext(ctx context.Context, operation string) context.Context {
	return transport.NewServerContext(ctx, operationTransport{operation: operation})
}

func testProjectName(value string) *v1.ProjectName {
	name, err := v1.ParseProjectName(value)
	if err != nil {
		panic(err)
	}
	return name
}

func TestMCPConstructionPolicy(t *testing.T) {
	for _, cfg := range []*conf.Server{
		{Mcp: &conf.Server_MCP{Enabled: true}},
		{Mcp: &conf.Server_MCP{Enabled: true, GrpcTarget: "127.0.0.1:1", Timeout: durationpb.New(-time.Second)}},
	} {
		handler, cleanup, err := NewMCPServer(cfg, project.NewIdentity("test"))
		if err == nil || handler != nil || cleanup != nil {
			t.Fatal("invalid MCP configuration accepted")
		}
	}
	handler, cleanup, err := NewMCPServer(&conf.Server{Mcp: &conf.Server_MCP{Enabled: false, GrpcTarget: "invalid target"}}, project.NewIdentity("test"))
	if err != nil || handler != nil || cleanup == nil {
		t.Fatal("disabled MCP created resources")
	}
	cleanup()
}
