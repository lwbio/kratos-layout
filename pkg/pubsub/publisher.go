package pubsub

import (
	"context"
	"fmt"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

type Publisher struct{ runtime *Runtime }

// NewPublisher creates a publisher backed by a non-nil runtime.
func NewPublisher(r *Runtime) (*Publisher, error) {
	if r == nil {
		return nil, fmt.Errorf("pubsub: runtime is required")
	}
	return &Publisher{runtime: r}, nil
}

// Publish returns the message ID and waits for the broker's confirmation.
// The ID is also returned on an unknown outcome; reuse it with WithMessageID
// if the caller decides to retry.
func (p *Publisher) Publish(ctx context.Context, event PbEvent, value proto.Message, opts ...PublishOption) (string, error) {
	if p == nil || p.runtime == nil {
		return "", fmt.Errorf("pubsub: publisher requires a runtime")
	}
	o, err := preparePublishOptions(opts)
	if err != nil {
		return o.messageID, err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return o.messageID, err
	}
	if err = binding.validateMessage(value); err != nil {
		return o.messageID, err
	}
	body, err := proto.Marshal(value)
	if err != nil {
		return o.messageID, err
	}
	return p.runtime.publishMessage(ctx, Message{ID: o.messageID, Kind: Event, Operation: binding.operation, ContentType: protobufContentType, Body: body, CorrelationID: o.correlationID, Headers: o.headers})
}

type publishOptions struct {
	messageID, correlationID string
	headers                  amqp.Table
}

// PublishOption configures publishing. Only options returned by this package
// are supported; option state is immutable and can be reused concurrently.
type PublishOption interface{ apply(*publishOptions) error }
type publishOption func(*publishOptions) error

func (f publishOption) apply(o *publishOptions) error { return f(o) }

func WithMessageID(id string) PublishOption {
	return publishOption(func(o *publishOptions) error {
		if len(id) > 255 {
			return fmt.Errorf("pubsub: message ID must not exceed 255 bytes")
		}
		o.messageID = id
		return nil
	})
}

func WithCorrelationID(id string) PublishOption {
	return publishOption(func(o *publishOptions) error {
		if len(id) > 255 {
			return fmt.Errorf("pubsub: correlation ID must not exceed 255 bytes")
		}
		o.correlationID = id
		return nil
	})
}

// WithHeaders snapshots and validates metadata immediately; Publish returns any
// error. Do not mutate headers concurrently with this call. Valid repeated options
// replace headers. AMQP values support 64 nesting levels; cycles are rejected.
func WithHeaders(headers amqp.Table) PublishOption {
	snapshot, err := cloneHeaderValue(headers, 0, true)
	if err == nil {
		for key := range headers {
			name := strings.ToLower(key)
			if strings.HasPrefix(name, "pubsub-") || strings.HasPrefix(name, "x-") || name == "traceparent" || name == "tracestate" || name == "baggage" {
				err = fmt.Errorf("pubsub: reserved header %q", key)
				break
			}
		}
	}
	return publishOption(func(o *publishOptions) error {
		if err != nil {
			return err
		}
		o.headers = snapshot.(amqp.Table)
		return nil
	})
}

func preparePublishOptions(opts []PublishOption) (publishOptions, error) {
	var o publishOptions
	var firstErr error
	for _, option := range opts {
		var err error
		if option == nil {
			err = fmt.Errorf("pubsub: nil publish option")
		} else {
			err = option.apply(&o)
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return o, firstErr
	}
	// Only the final selected snapshot is copied, once per publish.
	copied, err := cloneHeaderValue(o.headers, 0, false)
	o.headers = copied.(amqp.Table)
	return o, err
}

func cloneHeaderValue(value any, depth int, validate bool) (any, error) {
	if validate && depth > 64 {
		return nil, fmt.Errorf("pubsub: headers exceed 64 nesting levels or contain a cycle")
	}
	switch v := value.(type) {
	case amqp.Table:
		if v == nil {
			return amqp.Table(nil), nil
		}
		result := make(amqp.Table, len(v))
		for k, item := range v {
			if validate && len(k) > 255 {
				return nil, fmt.Errorf("pubsub: header keys must not exceed 255 bytes")
			}
			copied, err := cloneHeaderValue(item, depth+1, validate)
			if err != nil {
				return nil, err
			}
			result[k] = copied
		}
		return result, nil
	case []any:
		if v == nil {
			return []any(nil), nil
		}
		result := make([]any, len(v))
		for i, item := range v {
			copied, err := cloneHeaderValue(item, depth+1, validate)
			if err != nil {
				return nil, err
			}
			result[i] = copied
		}
		return result, nil
	case []byte:
		return append([]byte(nil), v...), nil
	default:
		// Validate scalars without recursively visiting caller-owned containers.
		if validate {
			if err := (amqp.Table{"value": value}).Validate(); err != nil {
				return nil, fmt.Errorf("pubsub: invalid header value: %w", err)
			}
		}
		return value, nil
	}
}
