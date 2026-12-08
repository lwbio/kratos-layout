package pubsub

import (
	"context"
	"fmt"

	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/protobuf/proto"
)

// RawHandler receives the protobuf wire payload associated with its bound event.
// Return Permanent for payload decoding errors that cannot succeed on retry.
type RawHandler func(context.Context, []byte) error

// Subscriber is a Kratos transport.Server. Register subscriptions before starting
// the app. A shared runtime must have exactly one lifecycle owner: register either
// this subscriber or its runtime with kratos.Server, not both.
type Subscriber struct{ runtime *Runtime }

var _ transport.Server = (*Subscriber)(nil)

// NewSubscriber creates a subscription server backed by a non-nil runtime.
func NewSubscriber(r *Runtime) (*Subscriber, error) {
	if r == nil {
		return nil, fmt.Errorf("pubsub: runtime is required")
	}
	return &Subscriber{runtime: r}, nil
}

func (s *Subscriber) Start(ctx context.Context) error { return s.runtime.Start(ctx) }
func (s *Subscriber) Stop(ctx context.Context) error  { return s.runtime.Stop(ctx) }

// SubscribeRaw binds a raw protobuf payload handler to an enum event.
// Use Subscribe for statically checked, automatically decoded protobuf handlers.
// The queue identity combines the original handler's full name and event name.
func (s *Subscriber) SubscribeRaw(handler RawHandler, event PbEvent, opts ...SubscriptionOption) error {
	id, err := HandlerIdentity(handler)
	if err != nil {
		return err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return err
	}
	return s.subscribe(id, handler, binding, opts...)
}

// Subscribe binds a typed protobuf handler. T and P are inferred from the handler;
// P must be a pointer to T and implement proto.Message. Each delivery gets a new
// message. Decode failures are permanent; business errors keep their semantics.
func (s *Subscriber) Subscribe[T any, P interface {
	*T
	proto.Message
}](handler func(context.Context, P) error, event PbEvent, opts ...SubscriptionOption) error {
	dispatch, err := decodeHandler(handler)
	if err != nil {
		return err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return err
	}
	if err := binding.validateMessage(P(new(T))); err != nil {
		return err
	}
	// Derive identity from the business function, not the decoding closure.
	id, err := HandlerIdentity(handler)
	if err != nil {
		return err
	}
	return s.subscribe(id, dispatch, binding, opts...)
}

func (s *Subscriber) subscribe(id string, dispatch RawHandler, binding eventBinding, opts ...SubscriptionOption) error {
	if s == nil || s.runtime == nil {
		return fmt.Errorf("pubsub: subscriber requires a runtime")
	}
	// Protobuf event names cannot contain |, so the final separator is unambiguous.
	// Keep the identity printable for operational diagnostics.
	sub := Subscription{Identity: id + "|" + binding.operation}
	for _, apply := range opts {
		if apply == nil {
			return fmt.Errorf("pubsub: nil subscription option")
		}
		apply(&sub)
	}
	if sub.Identity == "" {
		return fmt.Errorf("pubsub: subscription identity must not be empty")
	}
	sub.Kind = Event
	sub.Operations = []string{binding.operation}
	sub.Handler = func(ctx context.Context, m Message) error {
		if m.ContentType != protobufContentType {
			return Permanent("INVALID_EVENT", "event payload must use protobuf encoding")
		}
		return dispatch(ctx, m.Body)
	}
	_, err := s.runtime.Register(sub)
	return err
}

func decodeHandler[T any, P interface {
	*T
	proto.Message
}](handler func(context.Context, P) error) (RawHandler, error) {
	if handler == nil {
		return nil, fmt.Errorf("event handler must be a non-nil function")
	}
	return func(ctx context.Context, data []byte) error {
		payload := P(new(T))
		if err := proto.Unmarshal(data, payload); err != nil {
			return Permanent("INVALID_EVENT", "invalid protobuf event payload")
		}
		return handler(ctx, payload)
	}, nil
}
