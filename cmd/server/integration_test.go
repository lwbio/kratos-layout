//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lwbio/kit/pubsub"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/idem"
	"github.com/lwbio/kit/project"
	"github.com/lwbio/kit/validate"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/server"
	"github.com/go-kratos/kratos-layout/internal/service"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/uuid"
	"github.com/lwbio/kit/aip/pagination"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.einride.tech/aip/filtering"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// This test uses actual MySQL, RabbitMQ, gRPC and MCP Streamable HTTP.
func TestMCPTodoLifecycle(t *testing.T) {
	t.Run("transactional", func(t *testing.T) { testMCPTodoLifecycle(t, false) })
	t.Run("redis", func(t *testing.T) { testMCPTodoLifecycle(t, true) })
}
func testMCPTodoLifecycle(t *testing.T, redisMode bool) {
	source, broker := os.Getenv("TEST_DATABASE_SOURCE"), os.Getenv("TEST_RABBITMQ_URL")
	if source == "" || broker == "" {
		t.Fatal("set TEST_DATABASE_SOURCE and TEST_RABBITMQ_URL to disposable services")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	sc := &conf.Server{Http: &conf.Server_HTTP{}, Mcp: &conf.Server_MCP{Enabled: true, GrpcTarget: listener.Addr().String(), Timeout: durationpb.New(3 * time.Second)}}
	dc := &conf.Data{
		Database:  &conf.Data_Database{Driver: "mysql", Source: source, AutoMigrate: true},
		Messaging: &conf.Data_Messaging{Url: broker, Namespace: "mcp-test-" + uuid.NewString(), InstanceId: "mcp-test"},
	}
	if redisMode {
		addr := os.Getenv("TEST_REDIS_ADDR")
		if addr == "" {
			t.Fatal("set TEST_REDIS_ADDR for Redis mode")
		}
		dc.Redis = &conf.Data_Redis{Addr: addr}
	}
	d, cleanup, err := data.NewData(dc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	events, closeEvents := data.NewTodoEvents()
	t.Cleanup(closeEvents)
	publisher, err := data.NewPubRepo(d)
	if err != nil {
		t.Fatal(err)
	}
	if !redisMode {
		if err := idem.Migrate(ctx, d.DB(ctx)); err != nil {
			t.Fatal(err)
		}
	}
	repo := integrationRepo(t, d)
	counter := &countingPub{delegate: publisher}
	policy := transactionalPolicy()
	if redisMode {
		policy = idem.Server(d.Cache(), idem.WithOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo))
	}
	svc := service.NewTodoService(biz.NewUsecase(repo, events, counter, data.NewTransaction(d), nil, slog.Default()))
	sub, err := server.NewSubServer(d, &conf.Data{Messaging: &conf.Data_Messaging{InstanceId: "mcp-test"}}, svc)
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Start(ctx); err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		ctx = operationContext(ctx, info.FullMethod)
		return validate.Validator()(policy(func(ctx context.Context, req any) (any, error) { return next(ctx, req) }))(ctx, req)
	}), grpc.ChainStreamInterceptor(validate.StreamInterceptor()))
	v1.RegisterTodoServiceServer(gs, svc)
	go gs.Serve(listener)
	t.Cleanup(gs.Stop)
	handler, closeMCP, err := server.NewMCPServer(sc, project.NewIdentity(Name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeMCP)
	conn, err := grpc.NewClient(sc.GetMcp().GetGrpcTarget(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	httpServer := server.NewHTTPServer(sc, svc, handler, nil, d)
	if !redisMode {
		// SQL mode explicitly selects the transactional middleware for this test.
		httpServer = khttp.NewServer(khttp.Middleware(validate.Validator(), transactionalPolicy()))
		v1.RegisterTodoServiceHTTPServer(httpServer, svc)
		httpServer.Handle("/mcp", handler)
	}
	hs := httptest.NewServer(httpServer)
	t.Cleanup(hs.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "integration", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: hs.URL + "/mcp", DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	call := func(method string, args any, out proto.Message) *mcp.CallToolResult {
		t.Helper()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_" + method, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		if result.IsError {
			t.Fatalf("%s: %+v", method, result)
		}
		if out != nil {
			payload, err := json.Marshal(result.StructuredContent)
			if err != nil {
				t.Fatal(err)
			}
			if err := protojson.Unmarshal(payload, out); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	title := "mcp-" + uuid.NewString()[:12]
	var created v1.Todo
	createID := uuid.NewString()
	// Reject before claiming: the same ID remains usable for the corrected command.
	_, invalidErr := v1.NewTodoServiceClient(conn).CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default",
		RequestId: createID, Todo: &v1.Todo{Title: strings.Repeat("界", 21)},
	})
	if kerrors.Code(invalidErr) != 400 || kerrors.Reason(invalidErr) != "VALIDATOR" {
		t.Fatalf("gRPC validation before idempotency: %v", invalidErr)
	}
	// MCP must defer length validation to gRPC and must not consume request_id.
	rejected, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_CreateTodo", Arguments: map[string]any{"parent": "projects/default", "todo": map[string]any{"title": strings.Repeat("界", 21)}, "requestId": createID}})
	if err != nil || rejected == nil || !rejected.IsError {
		t.Fatalf("MCP invalid title: %v %v", rejected, err)
	}
	rejection, err := json.Marshal(rejected.StructuredContent)
	if err != nil || !strings.Contains(string(rejection), "VALIDATOR") {
		t.Fatalf("validation did not come from gRPC: %s %v", rejection, err)
	}
	createArgs := map[string]any{"parent": "projects/default", "todo": map[string]any{"title": title, "content": "preserve me"}, "requestId": createID}
	call("CreateTodo", createArgs, &created)
	var replay v1.Todo
	call("CreateTodo", createArgs, &replay)
	if !proto.Equal(&created, &replay) {
		t.Fatal("MCP create replay changed response")
	}
	grpcClient := v1.NewTodoServiceClient(conn)
	createReq := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: title, Content: "preserve me"}, RequestId: createID}
	grpcReplay, err := grpcClient.CreateTodo(ctx, createReq)
	if err != nil || !proto.Equal(&created, grpcReplay) {
		t.Fatalf("gRPC replay: %v %v", grpcReplay, err)
	}
	httpConn, err := khttp.NewClient(ctx, khttp.WithEndpoint(hs.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer httpConn.Close()
	if _, err := v1.NewTodoServiceHTTPClient(httpConn).ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: -1}); kerrors.Reason(err) != "VALIDATOR" {
		t.Fatalf("HTTP pagination validation: %v", err)
	}
	watch, err := grpcClient.WatchTodos(ctx, &v1.WatchTodosRequest{Parent: "projects/default", PageSize: -1})
	if err == nil {
		_, err = watch.Recv()
	}
	if kerrors.Reason(err) != "VALIDATOR" {
		t.Fatalf("gRPC Watch validation: %v", err)
	}
	httpReplay, err := v1.NewTodoServiceHTTPClient(httpConn).CreateTodo(ctx, createReq)
	if err != nil || !proto.Equal(&created, httpReplay) {
		t.Fatalf("HTTP replay: %v %v", httpReplay, err)
	}

	httpClient := v1.NewTodoServiceHTTPClient(httpConn)
	gotHTTP, err := httpClient.GetTodo(ctx, &v1.GetTodoRequest{Name: created.Name})
	if err != nil || !proto.Equal(&created, gotHTTP) {
		t.Fatalf("HTTP resource route: %v %v", gotHTTP, err)
	}
	noChange, err := httpClient.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: created.Name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"update_time"}}})
	if err != nil || !proto.Equal(&created, noChange) {
		t.Fatalf("HTTP output-only mask: %v %v", noChange, err)
	}
	filtered, err := httpClient.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: 101, Filter: `title="` + created.Title + `"`, OrderBy: "create_time desc"})
	if err != nil || len(filtered.GetTodos()) != 1 || filtered.Todos[0].Name != created.Name {
		t.Fatalf("HTTP AIP query: %v %v", filtered, err)
	}
	syncStream, err := grpcClient.SyncTodos(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := syncStream.Send(&v1.SyncTodosRequest{Parent: "projects/default", Action: "create", Todo: createReq.Todo, RequestId: createID}); err != nil {
		t.Fatal(err)
	}
	syncReply, err := syncStream.Recv()
	if err != nil || syncReply.GetTodo().GetName() == "" || syncReply.GetTodo().GetName() == created.Name {
		t.Fatalf("Sync direct create: %v %v", syncReply, err)
	}
	syncStream.CloseSend()
	httpSync, err := v1.NewTodoServiceHTTPClient(httpConn).SyncTodos(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := httpSync.Send(&v1.SyncTodosRequest{Parent: "projects/default", Action: "create", Todo: createReq.Todo, RequestId: createID}); err != nil {
		t.Fatal(err)
	}
	httpSyncReply, err := httpSync.Recv()
	if err != nil || httpSyncReply.GetTodo().GetName() == "" || httpSyncReply.GetTodo().GetName() == created.Name || httpSyncReply.GetTodo().GetName() == syncReply.GetTodo().GetName() {
		t.Fatalf("HTTP Sync direct create: %v %v", httpSyncReply, err)
	}
	httpSync.CloseSend()
	// Sync commands execute independently of unary request-id replay.
	for _, todo := range []*v1.Todo{syncReply.GetTodo(), httpSyncReply.GetTodo()} {
		name, err := v1.ParseTodoName(todo.Name)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.DeleteTodo(ctx, name); err != nil {
			t.Fatal(err)
		}
	}

	if counter.count.Load() != 3 {
		t.Fatalf("create published %d times", counter.count.Load())
	}
	conflict, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_CreateTodo", Arguments: map[string]any{"parent": "projects/default", "todo": map[string]any{"title": "conflict"}, "requestId": createID}})
	if err != nil || !conflict.IsError {
		t.Fatalf("conflict accepted: %v %v", conflict, err)
	}
	id, err := uuid.Parse(strings.TrimPrefix(created.Name, "projects/default/todos/"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		repo.DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (id).String()})
	})
	if created.CreateTime == nil || created.State != v1.Todo_ACTIVE {
		t.Fatalf("invalid created todo: %v", &created)
	}
	var fetched v1.Todo
	call("GetTodo", map[string]any{"name": created.Name}, &fetched)
	if fetched.Title != title {
		t.Fatal("get did not reach the persisted record")
	}
	var list v1.ListTodosResponse
	call("ListTodos", map[string]any{"parent": "projects/default", "filter": "title=\"" + title + "\"", "pageSize": 10}, &list)
	if len(list.Todos) != 1 || list.Todos[0].Name != created.Name {
		t.Fatalf("list filter failed: %v", &list)
	}

	var ignored v1.Todo
	call("UpdateTodo", map[string]any{"todo": map[string]any{"name": created.Name, "title": strings.Repeat("x", 21), "content": strings.Repeat("x", 201)}, "updateMask": "updateTime"}, &ignored)
	if !proto.Equal(&created, &ignored) {
		t.Fatal("MCP unselected fields changed state")
	}
	var updated v1.Todo
	updateArgs := map[string]any{"todo": map[string]any{"name": created.Name, "completed": true}, "updateMask": "completed", "requestId": uuid.NewString()}
	call("UpdateTodo", updateArgs, &updated)
	if !updated.Completed || updated.Content != "preserve me" {
		t.Fatalf("field mask did not survive MCP: %v", &updated)
	}
	invalid, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_CreateTodo", Arguments: map[string]any{"parent": "projects/default", "todo": map[string]any{"title": strings.Repeat("x", 21)}}})
	if err != nil || !invalid.IsError {
		t.Fatalf("business validation bypassed: %+v %v", invalid, err)
	}
	// A different write must not be undone by an earlier request's retry.
	call("UpdateTodo", map[string]any{"todo": map[string]any{"name": created.Name, "content": "later"}, "updateMask": "content", "requestId": uuid.NewString()}, nil)
	call("UpdateTodo", updateArgs, &replay)
	if !proto.Equal(&updated, &replay) {
		t.Fatal("update replay did not return historical result")
	}
	call("GetTodo", map[string]any{"name": created.Name}, &fetched)
	if fetched.Content != "later" {
		t.Fatal("update replay overwrote newer state")
	}
	deleteArgs := map[string]any{"name": created.Name, "requestId": uuid.NewString()}
	call("DeleteTodo", deleteArgs, nil)
	call("DeleteTodo", deleteArgs, nil)
	call("UpdateTodo", updateArgs, &replay)
	if !proto.Equal(&updated, &replay) {
		t.Fatal("update replay failed after delete")
	}
	call("CreateTodo", createArgs, &replay)
	if !proto.Equal(&created, &replay) {
		t.Fatal("create replay failed after delete")
	}
	for _, requestID := range []string{"", uuid.NewString()} {
		failed, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_DeleteTodo", Arguments: map[string]any{"name": created.Name, "requestId": requestID}})
		if err != nil || !failed.IsError {
			t.Fatalf("new delete must return not found: %v %v", failed, err)
		}
	}
	if counter.count.Load() != 6 {
		t.Fatalf("expected six writes, published %d", counter.count.Load())
	}
	missing, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "TodoService_GetTodo", Arguments: map[string]any{"name": created.Name}})
	if err != nil || !missing.IsError {
		t.Fatalf("not-found not mapped to tool error: %+v %v", missing, err)
	}
}

// Requires a disposable MySQL database and RabbitMQ >=4.2; see README.
func TestMySQLRabbitMQTodoLifecycle(t *testing.T) {
	source, url := os.Getenv("TEST_DATABASE_SOURCE"), os.Getenv("TEST_RABBITMQ_URL")
	if source == "" || url == "" {
		t.Fatal("set TEST_DATABASE_SOURCE and TEST_RABBITMQ_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	namespace := "todo-test-" + uuid.NewString()
	consumerLogs := make(map[string]chan slog.Record)
	newInstance := func(id string) (*data.Data, biz.TodoEvents, *pubsub.Subscriber) {
		d, cleanup, err := data.NewData(&conf.Data{Database: &conf.Data_Database{Driver: "mysql", Source: source, AutoMigrate: true}, Messaging: &conf.Data_Messaging{Url: url, Namespace: namespace, InstanceId: id}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cleanup)
		events, closeEvents := data.NewTodoEvents()
		t.Cleanup(closeEvents)
		records := make(chan slog.Record, 16)
		consumerLogs[id] = records
		logger := slog.New(consumerLogHandler{Handler: slog.Default().Handler(), records: records})
		runtime, err := server.NewSubServer(d, &conf.Data{Messaging: &conf.Data_Messaging{InstanceId: id}}, service.NewTodoService(biz.NewUsecase(nil, events, nil, nil, nil, logger), logger))
		if err != nil {
			t.Fatal(err)
		}
		if err := runtime.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return d, events, runtime
	}
	first, events1, runtime1 := newInstance("first")
	newInstance("second")
	repo := integrationRepo(t, first)
	client, err := data.NewPubRepo(first)
	if err != nil {
		t.Fatal(err)
	}
	uc := biz.NewUsecase(repo, events1, client, data.NewTransaction(first), nil, slog.Default())
	created := &biz.Todo{Title: "integration task", Content: "remove", Completed: true}
	err = uc.CreateTodo(ctx, testProjectName("projects/default"), created)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		repo.DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (created.ID).String()})
	})
	receive := func(action string) {
		t.Helper()
		var eventID string
		for _, instance := range []string{"first", "second"} {
			select {
			case record := <-consumerLogs[instance]:
				attrs := make(map[string]string)
				record.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
				if attrs["action"] != action || attrs["name"] != (&v1.TodoName{Project: created.Project, Todo: created.ID.String()}).String() || attrs["event_id"] == "" {
					t.Fatalf("incorrect consumer log: %v", attrs)
				}
				if eventID != "" && eventID != attrs["event_id"] {
					t.Fatal("instances consumed different events")
				}
				eventID = attrs["event_id"]
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	receive("created")
	// Verify MySQL's case-sensitive/no-padding filter semantics.
	for _, query := range []string{`title="integration task"`, `title="Integration Task"`, `title:"task"`, `title="integration task "`, `created_at>="2026-01-01T00:00:00Z"`} {
		f := parseIntegrationFilter(t, query)
		matches := query != `title="Integration Task"` && query != `title="integration task "`
		rows, _, err := biz.NewUsecase(repo, nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListFilter(f), biz.ListPage(pagination.Page{Size: 100}))
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, row := range rows {
			if row.ID == created.ID {
				found = true
			}
		}
		if found != matches {
			t.Fatalf("MySQL filter mismatch for %s", query)
		}
	}
	if err := uc.UpdateTodo(ctx, &biz.Todo{Project: "default", ID: created.ID, Title: created.Title}, []string{"title", "content", "completed"}); err != nil {
		t.Fatal(err)
	}
	receive("updated")
	name := &v1.TodoName{Project: created.Project, Todo: created.ID.String()}
	if err := uc.DeleteTodo(ctx, name); err != nil {
		t.Fatal(err)
	}
	receive("deleted")
	if _, err := uc.GetTodo(ctx, name); err != biz.ErrTodoNotFound {
		t.Fatalf("GetTodo after soft delete: got %v, want %v", err, biz.ErrTodoNotFound)
	}
	deleted, err := repo.GetTodo(ctx, name)
	if err != nil {
		t.Fatalf("repo should retain the soft-deleted record: %v", err)
	}
	if deleted.Status != biz.TodoStatusDeleted {
		t.Fatalf("soft-deleted record status: got %v, want %v", deleted.Status, biz.TodoStatusDeleted)
	}
	// Broker failure after commit must not turn a successful write into an error.
	if err := runtime1.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	committed := &biz.Todo{Title: "broker stopped"}
	err = uc.CreateTodo(ctx, testProjectName("projects/default"), committed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		repo.DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (committed.ID).String()})
	})
	if _, err := repo.GetTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (committed.ID).String()}); err != nil {
		t.Fatal(err)
	}
}

type integrationFilterRequest string

func (f integrationFilterRequest) GetFilter() string { return string(f) }
func parseIntegrationFilter(t *testing.T, value string) filtering.Filter {
	t.Helper()
	d, err := filtering.NewDeclarations(filtering.DeclareStandardFunctions(),
		filtering.DeclareIdent("id", filtering.TypeString), filtering.DeclareIdent("title", filtering.TypeString),
		filtering.DeclareIdent("content", filtering.TypeString), filtering.DeclareIdent("completed", filtering.TypeBool),
		filtering.DeclareIdent("created_at", filtering.TypeTimestamp), filtering.DeclareIdent("updated_at", filtering.TypeTimestamp))
	if err != nil {
		t.Fatal(err)
	}
	f, err := filtering.ParseFilter(integrationFilterRequest(value), d)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// Count attempts at publication, independently of possible broker redelivery.
type countingPub struct {
	delegate biz.PubRepo
	count    atomic.Int64
}

func (p *countingPub) TodoCreated(ctx context.Context, todo *biz.Todo) error {
	p.count.Add(1)
	if p.delegate != nil {
		return p.delegate.TodoCreated(ctx, todo)
	}
	return nil
}
func (p *countingPub) TodoUpdated(ctx context.Context, change *biz.TodoChange) error {
	p.count.Add(1)
	if p.delegate != nil {
		return p.delegate.TodoUpdated(ctx, change)
	}
	return nil
}
func (p *countingPub) TodoDeleted(ctx context.Context, todo *biz.Todo) error {
	p.count.Add(1)
	if p.delegate != nil {
		return p.delegate.TodoDeleted(ctx, todo)
	}
	return nil
}

func TestMySQLConcurrentIdempotency(t *testing.T) {
	source, broker := os.Getenv("TEST_DATABASE_SOURCE"), os.Getenv("TEST_RABBITMQ_URL")
	if source == "" || broker == "" {
		t.Fatal("set test database and RabbitMQ environment")
	}
	cfg := &conf.Data{Database: &conf.Data_Database{Driver: "mysql", Source: source, AutoMigrate: true}, Messaging: &conf.Data_Messaging{Url: broker, Namespace: "idempotency-test"}}
	// Independent pools model two service instances sharing only MySQL.
	first, closeFirst, err := data.NewData(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFirst()
	if err := idem.Migrate(context.Background(), first.DB(context.Background())); err != nil {
		t.Fatal(err)
	}
	second, closeSecond, err := data.NewData(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeSecond()
	publisher := &countingPub{}
	makeService := func(d *data.Data) *wrappedTodo {
		return wrapTodo(service.NewTodoService(biz.NewUsecase(integrationRepo(t, d), nil, publisher, data.NewTransaction(d), nil, slog.Default())), transactionalPolicy())
	}
	services := []*wrappedTodo{makeService(first), makeService(second)}
	request := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "concurrent-" + uuid.NewString()[:8]}, RequestId: uuid.NewString()}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const workers = 12
	results := make([]*v1.Todo, workers)
	failures := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], failures[i] = services[i%2].CreateTodo(ctx, proto.Clone(request).(*v1.CreateTodoRequest))
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < workers; i++ {
		if failures[i] != nil {
			t.Fatalf("worker %d: %v", i, failures[i])
		}
		if !proto.Equal(results[0], results[i]) {
			t.Fatalf("worker %d returned different result", i)
		}
	}
	id := uuid.MustParse(strings.TrimPrefix(results[0].Name, "projects/default/todos/"))
	defer integrationRepo(t, first).DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (id).String()})
	if publisher.count.Load() != 1 {
		t.Fatalf("concurrent duplicate published %d times", publisher.count.Load())
	}
	// Reconstruct all application objects on a new database pool, as after restart.
	third, closeThird, err := data.NewData(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeThird()
	replay, err := makeService(third).CreateTodo(ctx, request)
	if err != nil || !proto.Equal(results[0], replay) || publisher.count.Load() != 1 {
		t.Fatalf("restart replay: %v %v", replay, err)
	}
	rows, _, err := biz.NewUsecase(integrationRepo(t, first), nil, nil, nil, nil, nil).ListTodos(ctx, testProjectName("projects/default"), biz.ListFilter(parseIntegrationFilter(t, `title="`+request.Todo.Title+`"`)))
	if err != nil || len(rows) != 1 {
		t.Fatalf("duplicate rows: %d %v", len(rows), err)
	}
	// Updates and deletes share the same cross-instance serialization guarantee.
	updateRequest := &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: "projects/default/todos/" + id.String(), Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}, RequestId: uuid.NewString()}
	deleteRequest := &v1.DeleteTodoRequest{Name: "projects/default/todos/" + id.String(), RequestId: uuid.NewString()}
	for _, action := range []string{"update", "delete"} {
		start := make(chan struct{})
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				if action == "update" {
					results[i], failures[i] = services[i%2].UpdateTodo(ctx, proto.Clone(updateRequest).(*v1.UpdateTodoRequest))
				} else {
					_, failures[i] = services[i%2].DeleteTodo(ctx, proto.Clone(deleteRequest).(*v1.DeleteTodoRequest))
				}
			}(i)
		}
		close(start)
		wg.Wait()
		for i := 0; i < workers; i++ {
			if failures[i] != nil {
				t.Fatalf("%s worker %d: %v", action, i, failures[i])
			}
			if action == "update" && (!results[i].Completed || !proto.Equal(results[0], results[i])) {
				t.Fatalf("update replay mismatch: %v", results[i])
			}
		}
	}
	if publisher.count.Load() != 3 {
		t.Fatalf("expected one publish per mutation, got %d", publisher.count.Load())
	}
	// Omitting the key still performs two independent creates.
	unkeyed := proto.Clone(request).(*v1.CreateTodoRequest)
	unkeyed.RequestId = ""
	one, err := services[0].CreateTodo(ctx, unkeyed)
	if err != nil {
		t.Fatal(err)
	}
	defer integrationRepo(t, first).DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (uuid.MustParse(strings.TrimPrefix(one.Name, "projects/default/todos/"))).String()})
	two, err := services[1].CreateTodo(ctx, unkeyed)
	if err != nil {
		t.Fatal(err)
	}
	defer integrationRepo(t, first).DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (uuid.MustParse(strings.TrimPrefix(two.Name, "projects/default/todos/"))).String()})
	if one.Name == two.Name {
		t.Fatal("unkeyed creates were deduplicated")
	}

	// Different operations racing on one ID must not both commit.
	sharedID := uuid.NewString()
	beforePublish := publisher.count.Load()
	outcomes := make(chan error, 2)
	gate := make(chan struct{})
	go func() {
		<-gate
		_, err := services[0].UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: one.Name, Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}, RequestId: sharedID})
		outcomes <- err
	}()
	go func() {
		<-gate
		_, err := services[1].DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: one.Name, RequestId: sharedID})
		outcomes <- err
	}()
	close(gate)
	successes, conflicts := 0, 0
	for i := 0; i < 2; i++ {
		err := <-outcomes
		if err == nil {
			successes++
		} else if errors.Is(err, idem.ErrConflict) {
			conflicts++
		} else {
			t.Errorf("unexpected cross-operation error: %v", err)
		}
	}
	if successes != 1 || conflicts != 1 || publisher.count.Load() != beforePublish+1 {
		t.Fatalf("cross-operation race: success=%d conflict=%d publishes=%d", successes, conflicts, publisher.count.Load()-beforePublish)
	}

}

func transactionalPolicy() middleware.Middleware {
	return idem.Server(nil, idem.WithTransactionalOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo))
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

func TestMySQLCursorPagination(t *testing.T) {
	source, broker := os.Getenv("TEST_DATABASE_SOURCE"), os.Getenv("TEST_RABBITMQ_URL")
	if source == "" || broker == "" {
		t.Fatal("set disposable integration services")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d, cleanup, err := data.NewData(&conf.Data{
		Database:  &conf.Data_Database{Driver: "mysql", Source: source, AutoMigrate: true},
		Messaging: &conf.Data_Messaging{Url: broker, Namespace: "cursor-test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	repo := integrationRepo(t, d)
	parent := "projects/cursor-" + uuid.NewString()
	for _, title := range []string{"b", "a", "b", "c", "a", "c", "b"} {
		if err := repo.CreateTodo(ctx, &biz.Todo{Project: strings.TrimPrefix(parent, "projects/"), Status: biz.TodoStatusActive, Title: title}); err != nil {
			t.Fatal(err)
		}
	}
	svc := service.NewTodoService(biz.NewUsecase(repo, nil, nil, nil, nil, slog.Default()))
	for _, order := range []string{"", "title", "title desc", "create_time desc", "title desc,create_time", "create_time,update_time desc"} {
		want, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: parent, OrderBy: order, PageSize: 100})
		if err != nil {
			t.Fatal(err)
		}
		var token string
		var got []string
		for range 10 {
			page, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: parent, OrderBy: order, PageSize: 2, PageToken: token})
			if err != nil {
				t.Fatal(err)
			}
			for _, todo := range page.Todos {
				got = append(got, todo.Name)
			}
			token = page.NextPageToken
			if token == "" {
				break
			}
		}
		var names []string
		for _, todo := range want.Todos {
			names = append(names, todo.Name)
		}
		if strings.Join(got, ",") != strings.Join(names, ",") {
			t.Fatalf("order %q: got %v want %v", order, got, names)
		}
	}
}

// consumerLogHandler observes the log-only business handler without a Watch side effect.
type consumerLogHandler struct {
	slog.Handler
	records chan slog.Record
}

func (h consumerLogHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == "handle todo event" {
		select {
		case h.records <- record.Clone():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func integrationRepo(t *testing.T, d *data.Data) biz.TodoRepo {
	t.Helper()
	repo, err := data.NewTodoRepo(d)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}
