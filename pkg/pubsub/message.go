package pubsub

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/go-kratos/kratos-layout/pkg/pubsub/internal/protocol"
	"github.com/go-kratos/kratos-layout/pkg/pubsub/internal/transport"
)

type Message = protocol.Message
type Kind = protocol.Kind

const (
	Event = protocol.Event
)

var (
	ErrUnavailable = transport.ErrUnavailable
	ErrUnknown     = transport.ErrUnknown
	ErrUnroutable  = transport.ErrUnroutable
	ErrNack        = transport.ErrNack
	ErrClosed      = errors.New("pubsub: runtime closed")
)

// Failure contains a safe public error, never an internal error or stack trace.
type Failure struct{ Code, Message string }

func (e *Failure) Error() string { return e.Code + ": " + e.Message }
func Permanent(code, message string) error {
	if code == "" {
		code = "PERMANENT_FAILURE"
	}
	return &Failure{Code: code, Message: message}
}

type Handler func(context.Context, Message) error

// Middleware wraps a consumer handler. Configuration order is outermost first.
// A nil error means successful processing, including when next is not called.
type Middleware func(Handler) Handler

type deliveryKey struct{}

// MessageFromContext exposes stable IDs and attempt metadata to typed handlers.
// Treat the returned message and its headers as read-only.
func MessageFromContext(ctx context.Context) (Message, bool) {
	m, ok := ctx.Value(deliveryKey{}).(Message)
	return m, ok
}

type Subscription struct {
	Identity string
	Kind     Kind
	// Operations are event names or RabbitMQ topic patterns.
	Operations            []string
	Handler               Handler
	Concurrency, Prefetch int
	// Nil selects 1s,10s,60s; an empty non-nil slice disables business retries.
	Retries    []time.Duration
	Middleware []Middleware
}

// HandlerIdentity uses the full package/function name; closures can collide.
func HandlerIdentity(handler any) (string, error) {
	v := reflect.ValueOf(handler)
	if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
		return "", fmt.Errorf("handler must be a non-nil function")
	}
	f := runtime.FuncForPC(v.Pointer())
	if f == nil {
		return "", fmt.Errorf("handler identity unavailable")
	}
	return strings.TrimSuffix(f.Name(), "-fm"), nil
}

type SubscriptionOption func(*Subscription)

func WithSubscription(name string) SubscriptionOption {
	return func(s *Subscription) { s.Identity = name }
}
func WithConcurrency(workers, prefetch int) SubscriptionOption {
	return func(s *Subscription) { s.Concurrency = workers; s.Prefetch = prefetch }
}
func WithRetries(delays ...time.Duration) SubscriptionOption {
	return func(s *Subscription) { s.Retries = append([]time.Duration{}, delays...) }
}

// WithMiddleware appends subscription middleware inside Runtime middleware.
func WithMiddleware(middleware ...Middleware) SubscriptionOption {
	snapshot := append([]Middleware(nil), middleware...)
	return func(s *Subscription) { s.Middleware = append(s.Middleware, snapshot...) }
}

// Compose once at registration; invocation remains inside the runtime's panic
// recovery and instrumentation. Factory failures are startup configuration errors.
func wrapHandler(handler Handler, middleware []Middleware) (wrapped Handler, err error) {
	defer func() {
		if recover() != nil {
			wrapped, err = nil, fmt.Errorf("middleware factory panicked")
		}
	}()
	for _, m := range middleware {
		if m == nil {
			return nil, fmt.Errorf("nil subscription middleware")
		}
	}
	for i := len(middleware) - 1; i >= 0; i-- {
		handler = middleware[i](handler)
		if handler == nil {
			return nil, fmt.Errorf("middleware returned a nil handler")
		}
	}
	return handler, nil
}
