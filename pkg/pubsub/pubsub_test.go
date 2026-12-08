package pubsub

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/pkg/pubsub/internal/protocol"
	"github.com/go-kratos/kratos-layout/pkg/pubsub/internal/topology"
	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
)

func TestEventContractAndMetadata(t *testing.T) {
	r, err := New(Config{URL: "amqp://localhost", Namespace: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Stop(context.Background()) })
	publisher, _ := NewPublisher(r)
	subscriber, _ := NewSubscriber(r)
	if err := subscriber.Subscribe(func(context.Context, *v1.TodoDeletedEvent) error { return nil }, v1.Event_EVENT_TODO_CREATED); err == nil {
		t.Fatal("mismatched handler payload accepted")
	}
	if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_TODO_CREATED, &v1.TodoDeletedEvent{}); err == nil {
		t.Fatal("mismatched publish payload accepted")
	}
	if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_TODO_CREATED, (*v1.TodoCreatedEvent)(nil)); err == nil {
		t.Fatal("nil publish payload accepted")
	}
	for _, key := range []string{"pubsub-version", "PUBSUB-attempt", "traceparent", "x-death"} {
		if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_TODO_CREATED, &v1.TodoCreatedEvent{}, WithHeaders(amqp.Table{key: "spoof"})); err == nil {
			t.Fatalf("reserved header accepted: %s", key)
		}
	}
	original := []byte("original")
	option := WithHeaders(amqp.Table{"nested": amqp.Table{"bytes": original}})
	original[0] = 'X'
	first, err := preparePublishOptions([]PublishOption{option})
	if err != nil {
		t.Fatal(err)
	}
	first.headers["nested"].(amqp.Table)["bytes"].([]byte)[0] = 'Y'
	second, err := preparePublishOptions([]PublishOption{option})
	if err != nil || string(second.headers["nested"].(amqp.Table)["bytes"].([]byte)) != "original" {
		t.Fatalf("header snapshots shared: %v", err)
	}
	id, err := publisher.Publish(context.Background(), v1.Event_EVENT_TODO_CREATED, &v1.TodoCreatedEvent{}, WithMessageID("stable-id"))
	if id != "stable-id" || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unstarted publish: %s %v", id, err)
	}
	decoder, err := decodeHandler(func(context.Context, *v1.TodoCreatedEvent) error {
		t.Fatal("invalid payload invoked handler")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var failure *Failure
	if !errors.As(decoder(context.Background(), []byte{0xff}), &failure) {
		t.Fatal("decode failure is not permanent")
	}

	message := Message{ID: "id", Kind: Event, Operation: "todo.v1.Event.CREATED", ContentType: protobufContentType, Attempt: 2}
	wire := message.Publishing()
	if wire.Headers["pubsub-version"] != int32(1) {
		t.Fatal("missing new protocol version")
	}
	decoded, err := protocol.Decode(amqp.Delivery{Headers: wire.Headers, Type: wire.Type, MessageId: wire.MessageId, ContentType: wire.ContentType})
	if err != nil || decoded.Attempt != 2 || decoded.Operation != message.Operation {
		t.Fatalf("wire round trip: %v %v", decoded, err)
	}
	wire.Headers["pubsub-kind"] = "request"
	if _, err := protocol.Decode(amqp.Delivery{Headers: wire.Headers, Type: "request", MessageId: wire.MessageId, ContentType: wire.ContentType}); err == nil {
		t.Fatal("request protocol accepted")
	}
	if err := subscriber.Subscribe(func(context.Context, *v1.TodoCreatedEvent) error { return nil }, v1.Event_EVENT_TODO_CREATED, WithSubscription("stable")); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Subscribe(func(context.Context, *v1.TodoCreatedEvent) error { return nil }, v1.Event_EVENT_TODO_CREATED, WithSubscription("stable")); err == nil {
		t.Fatal("duplicate registration accepted")
	}
}

func TestBrokerDeliveryRecoveryAndDrain(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	namespace := "pubsub_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	r, err := New(Config{URL: url, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	publisher, _ := NewPublisher(r)
	subscriber, _ := NewSubscriber(r)
	var mu sync.Mutex
	attempts := map[string]int{}
	delivered := make(chan Message, 16)
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	handler := func(ctx context.Context, event *v1.TodoCreatedEvent) error {
		m, ok := MessageFromContext(ctx)
		if !ok {
			return Permanent("NO_METADATA", "missing context")
		}
		mu.Lock()
		attempts[event.Id]++
		count := attempts[event.Id]
		mu.Unlock()
		switch event.Id {
		case "retry":
			if count == 1 {
				return errors.New("transient failure")
			}
		case "permanent":
			return Permanent("INVALID", "invalid event")
		case "exhaust":
			return errors.New("always failing")
		case "drain":
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if event.Id == "trace" && !trace.SpanContextFromContext(ctx).IsValid() {
			return Permanent("TRACE", "trace lost")
		}
		delivered <- m
		return nil
	}
	if err := subscriber.Subscribe(handler, v1.Event_EVENT_TODO_CREATED, WithSubscription("consumer"), WithConcurrency(1, 4), WithRetries(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = subscriber.Stop(stopCtx)
	})
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	queue := protocol.Queue(namespace, "event", "consumer")
	exchange := namespace + ".pubsub.v1.events"
	defer func() {
		// Run before closing the administrative connection.
		releaseOnce.Do(func() { close(release) })
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = subscriber.Stop(stopCtx)
		for _, q := range []string{queue, topology.RetryQueue(queue, 1), topology.DeadQueue(queue)} {
			_, _ = ch.QueueDelete(q, false, false, false)
		}
		_ = ch.ExchangeDelete(exchange, false, false)
	}()
	if err := subscriber.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if r.State() != Ready {
		t.Fatal("not ready after start")
	}
	publish := func(eventID string, extra ...PublishOption) {
		t.Helper()
		opts := append([]PublishOption{WithMessageID(eventID), WithCorrelationID("correlation"), WithHeaders(amqp.Table{"tenant": "example"})}, extra...)
		if id, err := publisher.Publish(ctx, v1.Event_EVENT_TODO_CREATED, &v1.TodoCreatedEvent{Id: eventID}, opts...); err != nil || id != eventID {
			t.Fatalf("publish %s: %s %v", eventID, id, err)
		}
	}
	receive := func(id string) Message {
		t.Helper()
		select {
		case m := <-delivered:
			if m.ID != id {
				t.Fatalf("received %q, want %q", m.ID, id)
			}
			return m
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return Message{}
		}
	}
	publish("retry")
	m := receive("retry")
	if m.Attempt != 1 || m.CorrelationID != "correlation" || m.Headers["tenant"] != "example" {
		t.Fatalf("retry metadata lost: %+v", m)
	}
	for id, reason := range map[string]string{"permanent": "permanent_error", "exhaust": "retries_exhausted"} {
		publish(id)
		var dead amqp.Delivery
		eventually(t, ctx, func() bool {
			d, ok, err := ch.Get(topology.DeadQueue(queue), true)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				dead = d
			}
			return ok
		})
		if dead.MessageId != id || dead.Headers[protocol.DeadReasonHeader] != reason {
			t.Fatalf("wrong dead letter: %+v", dead)
		}
	}
	// Decode failures bypass the business handler and go straight to dead letters.
	binding, _ := resolveEvent(v1.Event_EVENT_TODO_CREATED)
	if _, err := r.publishMessage(ctx, Message{ID: "malformed", Kind: Event, Operation: binding.operation, ContentType: protobufContentType, Body: []byte{0xff}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, ctx, func() bool {
		d, ok, err := ch.Get(topology.DeadQueue(queue), true)
		if err != nil {
			t.Fatal(err)
		}
		if ok && (d.MessageId != "malformed" || d.Headers[protocol.DeadCodeHeader] != "INVALID_EVENT") {
			t.Fatalf("decode dead letter: %+v", d)
		}
		return ok
	})
	// Mandatory publishing must report an event with no destination.
	if _, err := publisher.Publish(ctx, v1.Event_EVENT_TODO_DELETED, &v1.TodoDeletedEvent{}); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("unroutable: %v", err)
	}

	// A consume-channel failure recovers without restarting the whole connection.
	r.mu.Lock()
	generation := r.gen
	r.mu.Unlock()
	_ = generation.consumers[0].first.ch.Close()
	eventually(t, ctx, func() bool { return r.State() == Recovering })
	eventually(t, ctx, func() bool { return r.State() == Ready })
	publish("channel-restored")
	receive("channel-restored")
	// A lost AMQP connection restores all registrations.
	_ = generation.session.Conn.Close()
	eventually(t, ctx, func() bool { return r.Stats().Reconnects > 0 && r.State() == Ready })
	publish("connection-restored")
	receive("connection-restored")
	// Trace context survives protobuf publication.
	traceID, _ := trace.TraceIDFromHex("00112233445566778899aabbccddeeff")
	spanID, _ := trace.SpanIDFromHex("0011223344556677")
	traceCtx := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	if _, err := publisher.Publish(traceCtx, v1.Event_EVENT_TODO_CREATED, &v1.TodoCreatedEvent{Id: "trace"}, WithMessageID("trace")); err != nil {
		t.Fatal(err)
	}
	traced := receive("trace")
	if !strings.Contains(traced.Headers["traceparent"].(string), traceID.String()) {
		t.Fatal("trace propagation lost")
	}
	publish("drain")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- subscriber.Stop(ctx) }()
	eventually(t, ctx, func() bool { return r.State() == Draining })
	select {
	case err := <-stopped:
		t.Fatalf("stop did not drain: %v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	receive("drain")
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if r.State() != Closed {
		t.Fatal("runtime not closed")
	}
	if _, err := publisher.Publish(ctx, v1.Event_EVENT_TODO_CREATED, &v1.TodoCreatedEvent{}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("closed runtime accepted publish: %v", err)
	}
	if err := subscriber.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts["permanent"] != 1 || attempts["exhaust"] != 2 || attempts["retry"] != 2 || attempts["malformed"] != 0 {
		t.Fatalf("attempt counts: %v", attempts)
	}
}

func eventually(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
