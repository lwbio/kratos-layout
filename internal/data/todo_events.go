package data

import (
	"context"
	"fmt"
	"sync"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	filterexpr "github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	"github.com/go-kratos/kratos-layout/pkg/pubsub"
	"github.com/google/uuid"
	"go.einride.tech/aip/filtering"
	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/go-kratos/kratos-layout/internal/biz"
)

const watchBufferSize = 64

type todoEvents struct {
	mu      sync.Mutex
	closed  bool
	watches map[*todoWatch]struct{}
}

func NewTodoEvents() (biz.TodoEvents, func()) {
	events := &todoEvents{watches: make(map[*todoWatch]struct{})}
	return events, events.close
}

// Deliver fans an already validated domain event out to local Watch clients.
func (e *todoEvents) Deliver(ctx context.Context, event *biz.TodoEvent) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	for watch := range e.watches {
		if !watch.matches(event.Before) && !watch.matches(event.After) {
			continue
		}
		select {
		case watch.events <- event:
		default:
			count, _ := otel.Meter("github.com/go-kratos/kratos-layout/internal/data").Int64Counter("todo.watch.overflow")
			count.Add(ctx, 1)
			watch.err = biz.ErrTodoWatchOverflow
			close(watch.done)
			delete(e.watches, watch)
		}
	}
	return nil
}
func (e *todoEvents) Subscribe(parent *v1.ProjectName, filter filtering.Filter) (biz.TodoSubscription, error) {
	if parent == nil {
		return nil, biz.ErrTodoInvalidArgument
	}
	if err := parent.Validate(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, biz.ErrTodoWatchClosed
	}
	predicate, err := filterexpr.Compile(filter, map[string]string{"parent": "string", "title": "string", "content": "string", "completed": "bool", "created_at": "time", "updated_at": "time", "status": "int"})
	if err != nil {
		return nil, biz.ErrTodoInvalidArgument
	}
	watch := &todoWatch{owner: e, parent: *parent, filter: predicate, events: make(chan *biz.TodoEvent, watchBufferSize), done: make(chan struct{})}
	e.watches[watch] = struct{}{}
	return watch, nil
}
func (e *todoEvents) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	for watch := range e.watches {
		watch.err = biz.ErrTodoWatchClosed
		close(watch.done)
		delete(e.watches, watch)
	}
}

type todoWatch struct {
	owner  *todoEvents
	parent v1.ProjectName
	filter *filterexpr.Predicate
	events chan *biz.TodoEvent
	done   chan struct{}
	err    error // published before done closes; protected by owner.mu for readers
}

func (w *todoWatch) matches(t *biz.Todo) bool {
	return t != nil && t.Project == w.parent.Project && w.filter.Matches(todoFilterValues(t))
}

func (w *todoWatch) Done() <-chan struct{} { return w.done }
func (w *todoWatch) Err() error            { w.owner.mu.Lock(); defer w.owner.mu.Unlock(); return w.err }
func (w *todoWatch) Recv(ctx context.Context) (*biz.TodoEvent, error) {
	select {
	case <-w.done:
		return nil, w.Err()
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.done:
		return nil, w.Err()
	case event := <-w.events:
		return event, nil
	}
}
func (w *todoWatch) Close() {
	w.owner.mu.Lock()
	defer w.owner.mu.Unlock()
	if _, ok := w.owner.watches[w]; ok {
		delete(w.owner.watches, w)
		w.err = biz.ErrTodoWatchClosed
		close(w.done)
	}
}

// pubRepo implements the domain publication interface using Data's shared Runtime.
type pubRepo struct{ pub *pubsub.Publisher }

func NewPubRepo(d *Data) (biz.PubRepo, error) {
	pub, err := pubsub.NewPublisher(d.runtime)
	if err != nil {
		return nil, err
	}
	return &pubRepo{pub: pub}, nil
}
func (r *pubRepo) TodoCreated(ctx context.Context, todo *biz.Todo) error {
	event := &v1.TodoCreatedEvent{Id: uuid.NewString(), EventTime: timestamppb.Now(), Todo: newTodoSnapshot(todo)}
	return r.publish(ctx, v1.Event_EVENT_TODO_CREATED, event, event.Id)
}
func (r *pubRepo) TodoUpdated(ctx context.Context, change *biz.TodoChange) error {
	event := &v1.TodoUpdatedEvent{Id: uuid.NewString(), EventTime: timestamppb.Now(), Before: newTodoSnapshot(change.Before), After: newTodoSnapshot(change.After)}
	return r.publish(ctx, v1.Event_EVENT_TODO_UPDATED, event, event.Id)
}
func (r *pubRepo) TodoDeleted(ctx context.Context, todo *biz.Todo) error {
	event := &v1.TodoDeletedEvent{Id: uuid.NewString(), EventTime: timestamppb.Now(), Before: newTodoSnapshot(todo)}
	return r.publish(ctx, v1.Event_EVENT_TODO_DELETED, event, event.Id)
}
func (r *pubRepo) publish(ctx context.Context, event v1.Event, payload proto.Message, id string) error {
	_, err := r.pub.Publish(ctx, event, payload, pubsub.WithMessageID(id))
	if err != nil {
		return fmt.Errorf("publish %s event %s: %w", event, id, err)
	}
	return nil
}

func newTodoSnapshot(t *biz.Todo) *v1.Todo {
	if t == nil {
		return nil
	}
	return &v1.Todo{Name: (&v1.TodoName{Project: t.Project, Todo: t.ID.String()}).String(), Title: t.Title, Content: t.Content, Completed: t.Completed, State: v1.Todo_State(t.Status), CreateTime: timestamppb.New(t.CreatedAt), UpdateTime: timestamppb.New(t.UpdatedAt)}
}

func todoFilterValues(t *biz.Todo) func(string) any {
	if t == nil {
		return nil
	}
	return func(field string) any {
		switch field {
		case "status":
			return int64(t.Status)
		case "parent":
			return t.Project
		case "title":
			return t.Title
		case "content":
			return t.Content
		case "completed":
			return t.Completed
		case "created_at":
			return t.CreatedAt
		case "updated_at":
			return t.UpdatedAt
		default:
			return nil
		}
	}
}
