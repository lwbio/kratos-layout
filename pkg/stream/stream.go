// Package stream provides lifecycle and write protection for server streams.
package stream

import (
	"context"
	"net/http"
	"time"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/grpc/metadata"
)

// Server is implemented by generated gRPC and Kratos HTTP server streams.
type Server[T any] interface {
	Context() context.Context
	Send(T) error
	SendHeader(metadata.MD) error
}

// Signal allows a producer to stop a blocked send, for example on queue overflow.
type Signal interface {
	Done() <-chan struct{}
	Err() error
}

type Sender[T any] struct {
	stream  Server[T]
	ctx     context.Context
	timeout time.Duration
}

// New uses timeout for each HTTP write. Calls to Open and Send must be sequential.
func New[T any](server Server[T], timeout time.Duration) *Sender[T] {
	if timeout <= 0 {
		panic("stream: write timeout must be positive")
	}
	return &Sender[T]{stream: server, ctx: Context(server.Context()), timeout: timeout}
}

// Context restores HTTP disconnect cancellation detached by Kratos streaming.
func Context(ctx context.Context) context.Context {
	if req, ok := khttp.RequestFromServerContext(ctx); ok {
		return req.Context()
	}
	return ctx
}

func (s *Sender[T]) Context() context.Context { return s.ctx }

// Open completes the SSE handshake even without a first message. Call it after
// validation and initial reads so failures can still return an HTTP error.
func (s *Sender[T]) Open() error {
	response, ok := khttp.ResponseWriterFromServerContext(s.stream.Context())
	if !ok {
		return nil
	}
	controller := http.NewResponseController(response)
	if err := controller.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
		return err
	}
	if err := s.stream.SendHeader(nil); err != nil {
		return err
	}
	if err := controller.Flush(); err != nil {
		return err
	}
	return controller.SetWriteDeadline(time.Time{})
}

// Send waits for delivery, cancellation or producer termination. A caller must
// return from the stream handler on error so gRPC cancels any blocked Send.
// HTTP writes are interrupted and joined before returning, allowing the handler
// to safely write its closing frame.
func (s *Sender[T]) Send(signal Signal, message T) error {
	select {
	case <-signal.Done():
		return signal.Err()
	default:
	}
	deadline, isHTTP := s.stream.(interface{ SetWriteDeadline(time.Time) error })
	if isHTTP {
		if err := deadline.SetWriteDeadline(time.Now().Add(s.timeout)); err != nil {
			return err
		}
	}
	result := make(chan error, 1)
	go func() { result <- s.stream.Send(message) }()
	interrupt := func(err error) error {
		if isHTTP {
			_ = deadline.SetWriteDeadline(time.Now())
			<-result
		}
		// For gRPC, returning from the handler cancels the in-flight Send.
		return err
	}
	select {
	case err := <-result:
		if isHTTP && err == nil {
			_ = deadline.SetWriteDeadline(time.Time{})
		}
		return err
	case <-signal.Done():
		return interrupt(signal.Err())
	case <-s.ctx.Done():
		return interrupt(s.ctx.Err())
	}
}
