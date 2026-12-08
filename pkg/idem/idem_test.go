package idem

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func redisPolicy(store Store) middleware.Middleware {
	return newServer(store, WithOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo))
}

type operationTransport struct {
	transport.Transporter
	operation string
}

func (t operationTransport) Operation() string { return t.operation }
func operationContext(ctx context.Context, operation string) context.Context {
	return transport.NewServerContext(ctx, operationTransport{operation: operation})
}

type requestStoreFake struct {
	mu                  sync.Mutex
	records             map[string]*Record
	claims              int
	claimErr, finishErr error
}

func copyRequest(r *Record) *Record {
	c := *r
	c.Response = append([]byte(nil), r.Response...)
	return &c
}
func (s *requestStoreFake) Claim(ctx context.Context, r *Record) (*Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	if s.claimErr != nil {
		return nil, false, s.claimErr
	}
	if s.records == nil {
		s.records = map[string]*Record{}
	}
	if old := s.records[r.RequestID]; old != nil {
		return copyRequest(old), false, nil
	}
	s.records[r.RequestID] = copyRequest(r)
	return copyRequest(r), true, nil
}
func (s *requestStoreFake) Finish(ctx context.Context, r *Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.finishErr != nil {
		return s.finishErr
	}
	old := s.records[r.RequestID]
	if old == nil || old.Owner != r.Owner || old.State != "PROCESSING" {
		return kerrors.New(503, "IDEMPOTENCY_UNAVAILABLE", "")
	}
	s.records[r.RequestID] = copyRequest(r)
	return nil
}
func TestRedisIdempotencyMiddleware(t *testing.T) {
	for _, failure := range []string{"none", "business", "finish", "claim", "panic", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			store := &requestStoreFake{}
			if failure == "claim" {
				store.claimErr = errors.New("offline")
			}
			if failure == "finish" {
				store.finishErr = errors.New("offline")
			}
			svc := redisPolicy(store)
			request := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "once"}, RequestId: uuid.NewString()}
			calls := 0
			ctx, cancel := context.WithCancel(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo))
			defer cancel()
			handler := svc(func(ctx context.Context, req any) (any, error) {
				calls++
				if failure == "business" {
					return nil, errors.New("business failed")
				}
				if failure == "panic" {
					panic("failed")
				}
				if failure == "cancel" {
					cancel()
				}
				return &v1.Todo{Name: uuid.NewString(), Title: "once"}, nil
			})
			if failure == "panic" {
				func() {
					defer func() {
						if recover() == nil {
							t.Error("panic swallowed")
						}
					}()
					_, _ = handler(ctx, request)
				}()
				if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request); !errors.Is(err, kerrors.New(409, "REQUEST_UNKNOWN", "")) || calls != 1 {
					t.Fatalf("panic retry: calls=%d err=%v", calls, err)
				}
				return
			}
			first, err := handler(ctx, request)
			switch failure {
			case "claim":
				if !errors.Is(err, kerrors.New(503, "IDEMPOTENCY_UNAVAILABLE", "")) || calls != 0 {
					t.Fatalf("fail open: calls=%d err=%v", calls, err)
				}
				return
			case "business", "finish":
				if !errors.Is(err, kerrors.New(409, "REQUEST_UNKNOWN", "")) {
					t.Fatalf("outcome: %v", err)
				}
				want := kerrors.New(409, "REQUEST_UNKNOWN", "")
				if failure == "finish" {
					want = kerrors.New(409, "REQUEST_PROCESSING", "")
				}
				if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request); !errors.Is(err, want) || calls != 1 {
					t.Fatalf("unsafe retry: calls=%d err=%v", calls, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			second, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request)
			if err != nil || calls != 1 || !proto.Equal(first.(proto.Message), second.(proto.Message)) {
				t.Fatalf("replay: %v calls=%d", err, calls)
			}
			conflict := proto.Clone(request).(*v1.CreateTodoRequest)
			conflict.Todo.Title = "changed"
			if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), conflict); !errors.Is(err, kerrors.New(400, "REQUEST_ID_CONFLICT", "")) {
				t.Fatalf("payload conflict: %v", err)
			}
			if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceDeleteTodo), &v1.DeleteTodoRequest{Name: uuid.NewString(), RequestId: request.RequestId}); !errors.Is(err, kerrors.New(400, "REQUEST_ID_CONFLICT", "")) {
				t.Fatalf("operation conflict: %v", err)
			}
		})
	}
}
func TestRedisIdempotencyConcurrentAndValidation(t *testing.T) {
	store := &requestStoreFake{}
	svc := redisPolicy(store)
	entered, release := make(chan struct{}), make(chan struct{})
	handler := svc(func(ctx context.Context, req any) (any, error) {
		close(entered)
		<-release
		return &v1.Todo{Title: "one"}, nil
	})
	request := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "one"}, RequestId: uuid.NewString()}
	done := make(chan error, 1)
	go func() {
		_, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request)
		done <- err
	}()
	<-entered
	if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request); !errors.Is(err, kerrors.New(409, "REQUEST_PROCESSING", "")) {
		t.Errorf("concurrent claim: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	claims := store.claims
	if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), &v1.CreateTodoRequest{Parent: "projects/default", RequestId: "invalid"}); err == nil || store.claims != claims {
		t.Fatal("validation consumed request ID")
	}
	// A transport middleware plus the service dispatch must only claim once.
	calls := 0
	nested := svc(svc(func(ctx context.Context, req any) (any, error) { calls++; return &v1.Todo{}, nil }))
	request.RequestId = uuid.NewString()
	if _, err := nested(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request); err != nil || calls != 1 || store.claims != claims+1 {
		t.Fatalf("double claim: %v", err)
	}
	// No ID works without Redis and never requires a stored response.
	svc = redisPolicy(nil)
	request.RequestId = ""
	if _, err := svc(func(context.Context, any) (any, error) { return &v1.Todo{}, nil })(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request); err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyMarkerDoesNotBypassAnotherCommand(t *testing.T) {
	store := &requestStoreFake{}
	svc := redisPolicy(store)
	child := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "child"}, RequestId: uuid.NewString()}
	parent := &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "parent"}, RequestId: uuid.NewString()}
	handler := svc(func(ctx context.Context, req any) (any, error) {
		return svc(func(context.Context, any) (any, error) { return &v1.Todo{Title: "child"}, nil })(ctx, child)
	})
	if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), parent); err != nil || store.claims != 2 {
		t.Fatalf("another command bypassed: claims=%d err=%v", store.claims, err)
	}
}

func TestIdempotencyPackageDefaults(t *testing.T) {
	store := &requestStoreFake{}
	request := &v1.CreateTodoRequest{Parent: "projects/default", RequestId: uuid.NewString(), Todo: &v1.Todo{Title: "once"}}
	calls := 0
	handler := newServer(store, WithOperations(v1.OperationTodoServiceCreateTodo), WithFinalizeTimeout(time.Second))(func(ctx context.Context, req any) (any, error) {
		calls++
		return &v1.Todo{Name: uuid.NewString(), Title: "once"}, nil
	})
	first, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), proto.Clone(request))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !proto.Equal(first.(proto.Message), second.(proto.Message)) {
		t.Fatal("default middleware did not replay the response")
	}
	if store.records[request.RequestId].Operation != v1.OperationTodoServiceCreateTodo {
		t.Fatal("default middleware did not resolve the RPC operation")
	}
	defer func() {
		if recover() == nil {
			t.Error("accepted invalid finalization timeout")
		}
	}()
	newServer(store, WithFinalizeTimeout(0))
}

// Transport identity is mandatory; unsupported mappings must never execute writes.
func TestIdempotencyTransportAndRequestImmutability(t *testing.T) {
	store := &requestStoreFake{}
	calls := 0
	handler := newServer(store, WithOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo))(func(context.Context, any) (any, error) {
		calls++
		return &v1.Todo{}, nil
	})
	req := &v1.UpdateTodoRequest{RequestId: uuid.NewString(), Todo: &v1.Todo{Name: uuid.NewString()}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "completed", "title"}}}
	for _, ctx := range []context.Context{context.Background(), operationContext(context.Background(), v1.OperationTodoServiceCreateTodo)} {
		if _, err := handler(ctx, req); err == nil {
			t.Fatal("missing/mismatched operation accepted")
		}
	}
	if calls != 0 || store.claims != 0 {
		t.Fatal("invalid transport executed a write")
	}
	before := proto.Clone(req)
	ctx := operationContext(context.Background(), v1.OperationTodoServiceUpdateTodo)
	if _, err := handler(ctx, req); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(req, before) {
		t.Fatal("middleware modified the business request")
	}
	req.UpdateMask.Paths = []string{"*"}
	if _, err := handler(ctx, req); err == nil {
		t.Fatal("wildcard treated as an explicit field list")
	}
	if calls != 1 {
		t.Fatal("conflicting request executed")
	}
}

func TestIdempotencyAllowlist(t *testing.T) {
	for _, scenario := range []string{"empty", "outside", "missing-id"} {
		t.Run(scenario, func(t *testing.T) {
			store := &requestStoreFake{claimErr: errors.New("must not access Redis")}
			req := &v1.CreateTodoRequest{Parent: "projects/default", RequestId: uuid.NewString()}
			var opts []Option
			switch scenario {
			case "outside":
				opts = []Option{WithOperations(v1.OperationTodoServiceDeleteTodo)}
			case "missing-id":
				opts = []Option{WithOperations(v1.OperationTodoServiceCreateTodo)}
				req.RequestId = ""
			}
			calls := 0
			handler := newServer(store, opts...)(func(_ context.Context, got any) (any, error) {
				calls++
				if got != req {
					t.Fatal("pass-through changed request")
				}
				return &v1.Todo{}, nil
			})
			if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), req); err != nil || calls != 1 || store.claims != 0 {
				t.Fatalf("pass-through: calls=%d claims=%d err=%v", calls, store.claims, err)
			}
		})
	}
	store := &requestStoreFake{}
	handler := newServer(store, WithOperations(v1.OperationTodoServiceCreateTodo))(func(context.Context, any) (any, error) {
		t.Fatal("invalid ID executed")
		return nil, nil
	})
	for _, id := range []string{uuid.Nil.String(), "00000000-0000-7000-8000-000000000001", "invalid", "f47ac10b58cc4372a5670e02b2c3d479", "urn:uuid:f47ac10b-58cc-4372-a567-0e02b2c3d479"} {
		if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), &v1.CreateTodoRequest{Parent: "projects/default", RequestId: id}); err == nil {
			t.Fatalf("accepted %q", id)
		}
	}
	if store.claims != 0 {
		t.Fatal("invalid ID claimed")
	}
}

func TestIdempotencyFingerprintKeepsMaskOrder(t *testing.T) {
	req := &v1.UpdateTodoRequest{RequestId: uuid.NewString(), UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "completed"}}}
	first, err := Fingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	req.UpdateMask.Paths = []string{"completed", "title"}
	second, err := Fingerprint(req)
	if err != nil || first == second {
		t.Fatal("fingerprint normalized field order")
	}
}

func TestRedisReplay(t *testing.T) {
	store := &requestStoreFake{}
	svc := redisPolicy(store)
	calls := 0
	handler := svc(func(context.Context, any) (any, error) { calls++; return &v1.Todo{Title: "saved"}, nil })
	req := &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: uuid.NewString(), Title: "saved"}, RequestId: uuid.NewString()}
	for _, paths := range [][]string{{"title", "content", "completed", "title"}, {"title", "content", "completed", "title"}} {
		req.UpdateMask = &fieldmaskpb.FieldMask{Paths: paths}
		if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceUpdateTodo), req); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatalf("identical requests executed %d times", calls)
	}
}

// State-machine tests replace storage without adding an alternate production API.
func newServer(store Store, opts ...Option) middleware.Middleware {
	return (&server{store: store, options: newOptions(opts...)}).middleware()
}

func TestServerRedisClientAndPrefix(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	prefix := "idem-direct-test:" + uuid.NewString() + ":"
	req := &v1.CreateTodoRequest{Parent: "projects/default", RequestId: uuid.NewString(), Todo: &v1.Todo{Title: "once"}}
	ctx := operationContext(context.Background(), v1.OperationTodoServiceCreateTodo)
	defer client.Del(ctx, prefix+req.RequestId)
	calls, optionCalls := 0, 0
	mw := Server(client, WithPrefix(prefix), WithOperations(v1.OperationTodoServiceCreateTodo), func(*options) { optionCalls++ })
	handler := mw(func(context.Context, any) (any, error) {
		calls++
		return &v1.Todo{Name: uuid.NewString(), Title: "once"}, nil
	})
	first, err := handler(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := handler(ctx, proto.Clone(req))
	if err != nil || calls != 1 || !proto.Equal(first.(proto.Message), second.(proto.Message)) {
		t.Fatalf("public Server replay: calls=%d err=%v", calls, err)
	}
	if optionCalls != 1 {
		t.Fatalf("option applied %d times", optionCalls)
	}
	if client.Exists(ctx, prefix+req.RequestId).Val() != 1 {
		t.Fatal("Server ignored custom prefix")
	}
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal("middleware closed caller-owned Redis client", err)
	}
}

func TestRequestIDUUIDFormats(t *testing.T) {
	for _, id := range []string{"F47AC10B-58CC-4372-A567-0E02B2C3D479"} {
		store := &requestStoreFake{}
		handler := redisPolicy(store)(func(context.Context, any) (any, error) { return &v1.Todo{}, nil })
		if _, err := handler(operationContext(context.Background(), v1.OperationTodoServiceCreateTodo), &v1.CreateTodoRequest{Parent: "projects/default", RequestId: id}); err != nil {
			t.Fatalf("valid UUID %s: %v", id, err)
		}
	}
}

func TestRequestIDCaseReplay(t *testing.T) {
	store := &requestStoreFake{}
	calls := 0
	handler := redisPolicy(store)(func(context.Context, any) (any, error) { calls++; return &v1.Todo{Title: "once"}, nil })
	req := &v1.CreateTodoRequest{Parent: "projects/default", RequestId: "F47AC10B-58CC-4372-A567-0E02B2C3D479"}
	ctx := operationContext(context.Background(), v1.OperationTodoServiceCreateTodo)
	if _, err := handler(ctx, req); err != nil {
		t.Fatal(err)
	}
	if req.RequestId != "F47AC10B-58CC-4372-A567-0E02B2C3D479" {
		t.Fatal("request mutated")
	}
	req.RequestId = "f47ac10b-58cc-4372-a567-0e02b2c3d479"
	if _, err := handler(ctx, req); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("executed %d times", calls)
	}
}

func TestTransactionalRequestContext(t *testing.T) {
	op := v1.OperationTodoServiceCreateTodo
	policy := Server(nil, WithTransactionalOperations(op))
	req := &v1.CreateTodoRequest{Parent: "projects/alpha", Todo: &v1.Todo{Title: "task"}, RequestId: uuid.NewString()}
	original := proto.Clone(req)
	var first Request
	var savedContext context.Context
	handler := policy(func(ctx context.Context, _ any) (any, error) {
		first = RequestFromContext(ctx)
		savedContext = ctx
		return &v1.Todo{}, nil
	})
	if _, err := handler(operationContext(context.Background(), op), req); err != nil {
		t.Fatal(err)
	}
	expected, err := Fingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != req.RequestId || first.Operation != op || first.Fingerprint != expected || !proto.Equal(original, req) {
		t.Fatalf("incorrect identity: %+v", first)
	}
	changed := proto.Clone(req).(*v1.CreateTodoRequest)
	changed.Parent = "projects/beta"
	_, err = policy(func(ctx context.Context, _ any) (any, error) {
		if RequestFromContext(ctx).Fingerprint == first.Fingerprint {
			t.Fatal("resource scope missing from fingerprint")
		}
		return nil, nil
	})(savedContext, changed)
	if err != nil {
		t.Fatal(err)
	}
	_, err = policy(func(ctx context.Context, _ any) (any, error) {
		if RequestFromContext(ctx) != (Request{}) {
			t.Fatal("identity leaked into unkeyed call")
		}
		return nil, nil
	})(savedContext, &v1.CreateTodoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = policy(func(ctx context.Context, _ any) (any, error) {
		if RequestFromContext(ctx) != first {
			t.Fatal("nested middleware lost request identity")
		}
		return nil, nil
	})(savedContext, req)
	if err != nil {
		t.Fatal(err)
	}
}

func TestIdempotencyModesCannotOverlap(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("overlapping modes accepted")
		}
	}()
	Server(nil, WithOperations(v1.OperationTodoServiceCreateTodo), WithTransactionalOperations(v1.OperationTodoServiceCreateTodo))
}
