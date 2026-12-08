package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	streamio "github.com/go-kratos/kratos-layout/pkg/stream"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/pkg/aip"
	"github.com/go-kratos/kratos-layout/pkg/aip/aippb"
	filterexpr "github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	kratoserrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	"go.einride.tech/aip/filtering"
	einridepagination "go.einride.tech/aip/pagination"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestTodoService() *TodoService {
	uc := biz.NewUsecase(newFakeTodoRepo(), &fakeTodoEvents{}, &fakeTodoEvents{}, testTransaction{}, nil, slog.Default())
	return NewTodoService(uc)
}

// fakeTodoRepo is an in-memory biz.TodoRepo used to test the service layer in
// isolation from the storage boundary. It preserves insertion order so list
// pagination is deterministic.
type fakeTodoRepo struct {
	biz.TodoRepo
	order []uuid.UUID
	todos map[uuid.UUID]*biz.Todo
}

func newFakeTodoRepo() biz.TodoRepo {
	return &fakeTodoRepo{todos: make(map[uuid.UUID]*biz.Todo)}
}

func (r *fakeTodoRepo) GetTodo(_ context.Context, name *v1.TodoName) (*biz.Todo, error) {
	todo, ok := r.todos[uuid.MustParse(name.Todo)]
	if !ok || todo.Status != biz.TodoStatusActive || todo.Project != name.Project {
		return nil, biz.ErrTodoNotFound
	}
	return cloneTodo(todo), nil
}

func (r *fakeTodoRepo) ListTodos(_ context.Context, opts ...biz.ListOption) ([]*biz.Todo, *pagination.Cursor, error) {
	options := biz.ListOptions{Page: pagination.Page{Size: pagination.DefaultPageSize}}
	for _, opt := range opts {
		opt(&options)
	}
	if options.Page.Size <= 0 {
		return nil, nil, biz.ErrTodoInvalidArgument
	}

	predicate, err := filterexpr.Compile(options.Filter, map[string]string{"status": "int", "project": "string", "name": "string", "title": "string", "content": "string", "completed": "bool", "created_at": "time", "updated_at": "time"})
	if err != nil {
		return nil, nil, err
	}
	crossProject := len(options.OrderBy.Fields) > 0 && options.OrderBy.Fields[0].Path == "project"
	todos := make([]*biz.Todo, 0, len(r.todos))
	for _, id := range r.order {
		if todo, ok := r.todos[id]; ok && predicate.Matches(func(field string) any {
			switch field {
			case "status":
				return int64(todo.Status)
			case "project":
				return todo.Project
			case "name":
				return (&v1.TodoName{Project: todo.Project, Todo: todo.ID.String()}).String()
			case "title":
				return todo.Title
			case "content":
				return todo.Content
			case "completed":
				return todo.Completed
			case "created_at":
				return todo.CreatedAt
			case "updated_at":
				return todo.UpdatedAt
			}
			return nil
		}) {
			todos = append(todos, cloneTodo(todo))
		}
	}

	if crossProject {
		sort.Slice(todos, func(i, j int) bool {
			if todos[i].Project != todos[j].Project {
				return todos[i].Project < todos[j].Project
			}
			return todos[i].ID.String() < todos[j].ID.String()
		})
	}
	start := 0
	values := options.Page.Cursor.Values()
	if len(values) > 0 {
		anchor := values[len(values)-1]
		for start < len(todos) {
			if crossProject {
				if todos[start].Project > values[0] || (todos[start].Project == values[0] && todos[start].ID.String() > anchor) {
					break
				}
			} else if todos[start].ID.String() > anchor {
				break
			}
			start++
		}
	}
	end := min(start+options.Page.Size, len(todos))
	var next *pagination.Cursor
	if end < len(todos) {
		last := todos[end-1]
		values := []string{last.ID.String()}
		if crossProject {
			values = append([]string{last.Project}, values...)
		}
		next = pagination.NewCursor(values...)
	}
	return todos[start:end], next, nil
}

func (r *fakeTodoRepo) CreateTodo(_ context.Context, todo *biz.Todo) error {
	todo.ID = uuid.Must(uuid.NewV7())
	todo.Status = biz.TodoStatusActive
	todo.CreatedAt = time.Now()
	todo.UpdatedAt = todo.CreatedAt
	r.order = append(r.order, todo.ID)
	r.todos[todo.ID] = cloneTodo(todo)
	return nil
}
func (r *fakeTodoRepo) UpdateTodo(_ context.Context, todo *biz.Todo, fields []string) error {
	current, ok := r.todos[todo.ID]
	if !ok || current.Status != biz.TodoStatusActive || current.Project != todo.Project {
		return biz.ErrTodoNotFound
	}
	updated := cloneTodo(current)
	for _, field := range fields {
		switch field {
		case "title":
			updated.Title = todo.Title
		case "content":
			updated.Content = todo.Content
		case "completed":
			updated.Completed = todo.Completed
		case "status":
			updated.Status = todo.Status
		}
	}
	if len(fields) > 0 {
		updated.UpdatedAt = time.Now()
	}
	r.todos[updated.ID] = cloneTodo(updated)
	*todo = *updated
	return nil
}
func (r *fakeTodoRepo) DeleteTodo(_ context.Context, name *v1.TodoName) error {
	if todo, ok := r.todos[uuid.MustParse(name.Todo)]; !ok || todo.Project != name.Project {
		return biz.ErrTodoNotFound
	}
	delete(r.todos, uuid.MustParse(name.Todo))
	return nil
}

func cloneTodo(todo *biz.Todo) *biz.Todo {
	if todo == nil {
		return nil
	}
	clone := *todo
	return &clone
}

func TestTodoServiceCRUD(t *testing.T) {
	ctx := context.Background()
	svc := newTestTodoService()

	created, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default",
		Todo: &v1.Todo{
			Title:     "write tests",
			Content:   "cover todo CRUD",
			Completed: false,
		},
	})
	if err != nil {
		t.Fatalf("CreateTodo() error = %v", err)
	}
	if _, err := v1.ParseTodoName(created.GetName()); err != nil {
		t.Fatalf("CreateTodo() id = %q, want a UUID", created.GetName())
	}
	if created.GetCreateTime() == nil || created.GetUpdateTime() == nil {
		t.Fatal("CreateTodo() did not set timestamps")
	}
	if created.GetState() != v1.Todo_ACTIVE {
		t.Fatalf("CreateTodo() status = %v, want active", created.GetState())
	}

	got, err := svc.GetTodo(ctx, &v1.GetTodoRequest{Name: created.GetName()})
	if err != nil {
		t.Fatalf("GetTodo() error = %v", err)
	}
	if got.GetTitle() != "write tests" || got.GetContent() != "cover todo CRUD" {
		t.Fatalf("GetTodo() = %+v, want created todo", got)
	}

	updated, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{
		Todo: &v1.Todo{
			Name:      created.GetName(),
			Title:     "write service tests",
			Completed: true,
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "completed"}},
	})
	if err != nil {
		t.Fatalf("UpdateTodo() error = %v", err)
	}
	if updated.GetTitle() != "write service tests" || !updated.GetCompleted() {
		t.Fatalf("UpdateTodo() = %+v, want updated title and completed", updated)
	}
	if updated.GetContent() != "cover todo CRUD" {
		t.Fatalf("UpdateTodo() content = %q, want original content", updated.GetContent())
	}
	// status is read-only: an update cannot move it, only DeleteTodo can.
	if updated.GetState() != v1.Todo_ACTIVE {
		t.Fatalf("UpdateTodo() status = %v, want active", updated.GetState())
	}

	if _, err := svc.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: created.GetName()}); err != nil {
		t.Fatalf("DeleteTodo() error = %v", err)
	}
	if _, err := svc.GetTodo(ctx, &v1.GetTodoRequest{Name: created.GetName()}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("GetTodo() after delete error = %v, want not found", err)
	}
}

func TestTodoServiceListTodosPagination(t *testing.T) {
	ctx := context.Background()
	svc := newTestTodoService()

	for _, title := range []string{"first", "second", "third"} {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: title}}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", title, err)
		}
	}

	firstPage, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: 2})
	if err != nil {
		t.Fatalf("ListTodos(first page) error = %v", err)
	}
	if len(firstPage.GetTodos()) != 2 {
		t.Fatalf("ListTodos(first page) len = %d, want 2", len(firstPage.GetTodos()))
	}
	if firstPage.GetNextPageToken() == "" {
		t.Fatal("ListTodos(first page) next_page_token is empty")
	}

	secondPage, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default",
		PageSize:  2,
		PageToken: firstPage.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("ListTodos(second page) error = %v", err)
	}
	if len(secondPage.GetTodos()) != 1 {
		t.Fatalf("ListTodos(second page) len = %d, want 1", len(secondPage.GetTodos()))
	}
	if secondPage.GetNextPageToken() != "" {
		t.Fatalf("ListTodos(second page) next_page_token = %q, want empty", secondPage.GetNextPageToken())
	}
	if secondPage.GetTodos()[0].GetTitle() != "third" {
		t.Fatalf("ListTodos(second page) title = %q, want third", secondPage.GetTodos()[0].GetTitle())
	}
}

func TestTodoServiceListTodosFilterAndOrderByValidation(t *testing.T) {
	ctx := context.Background()
	svc := newTestTodoService()

	for _, todo := range []*v1.Todo{
		{Title: "write docs", Content: "public docs", Completed: true},
		{Title: "fix bug", Content: "private bug", Completed: false},
		{Title: "fix api", Content: "public api", Completed: true},
	} {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: todo}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", todo.GetTitle(), err)
		}
	}

	// The fake evaluates the merged scope and caller filter; SQL translation is tested in data.
	reply, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default",
		PageSize: 10,
		Filter:   `title:"fix" AND completed`,
		OrderBy:  "title desc",
	})
	if err != nil {
		t.Fatalf("ListTodos(filter/order) error = %v", err)
	}
	if len(reply.GetTodos()) != 1 {
		t.Fatalf("ListTodos(filter/order) len = %d, want 1", len(reply.GetTodos()))
	}
	if reply.GetTodos()[0].GetTitle() != "fix api" {
		t.Fatalf("ListTodos(filter/order) first title = %q, want insertion order", reply.GetTodos()[0].GetTitle())
	}
}

func TestTodoServiceValidation(t *testing.T) {
	ctx := context.Background()
	svc := newTestTodoService()
	missingID := "projects/default/todos/" + uuid.Must(uuid.NewV7()).String()

	if _, err := svc.GetTodo(ctx, &v1.GetTodoRequest{Name: "not-a-uuid"}); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("GetTodo(malformed id) error = %v, want bad request", err)
	}
	if _, err := svc.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: ""}); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("DeleteTodo(empty id) error = %v, want bad request", err)
	}
	if _, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{
		Todo:       &v1.Todo{Name: missingID, Title: "missing mask"},
		UpdateMask: &fieldmaskpb.FieldMask{},
	}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("UpdateTodo(empty mask) error = %v, want bad request", err)
	}
	if _, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageToken: "bad-token"}); err == nil {
		t.Fatal("ListTodos(bad token) error = nil, want error")
	}
	if _, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", Filter: `unknown:"value"`}); err == nil {
		t.Fatal("ListTodos(unsupported filter) error = nil, want error")
	}
	if _, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", OrderBy: "content"}); err == nil {
		t.Fatal("ListTodos(unsupported order_by) error = nil, want error")
	}
	if _, err := svc.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: missingID}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("DeleteTodo(missing id) error = %v, want not found", err)
	}
}

func TestTodoServiceWatchTodos(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := newTestTodoService()

	for _, todo := range []*v1.Todo{
		{Title: "open task", Completed: false},
		{Title: "done task", Completed: true},
	} {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: todo}); err != nil {
			t.Fatalf("CreateTodo(%q) error = %v", todo.GetTitle(), err)
		}
	}

	stream := &watchTodosStream{fakeServerStream: fakeServerStream{ctx: ctx}, onSend: func(event *v1.TodoEvent) {
		if event.Todo.Title == "done task" {
			cancel()
		}
	}}
	if err := svc.WatchTodos(&v1.WatchTodosRequest{Parent: "projects/default",
		PageSize: 10,
	}, stream); !errors.Is(err, context.Canceled) {
		t.Fatalf("WatchTodos() error = %v", err)
	}
	if len(stream.events) != 2 {
		t.Fatalf("WatchTodos() events len = %d, want 2", len(stream.events))
	}
	if stream.events[0].GetAction() != "snapshot" || stream.events[0].GetTodo().GetTitle() != "open task" {
		t.Fatalf("WatchTodos() event = %+v, want open snapshot", stream.events[0])
	}
}

func TestTodoServiceSyncTodos(t *testing.T) {
	ctx := context.Background()
	svc := newTestTodoService()

	// Seed a record so the update and delete actions have a real target.
	seeded, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "seeded todo"}})
	if err != nil {
		t.Fatalf("CreateTodo() error = %v", err)
	}

	stream := &syncTodosStream{
		fakeServerStream: fakeServerStream{ctx: ctx},
		requests: []*v1.SyncTodosRequest{{
			Parent: "projects/default", Action: "create",
			Todo: &v1.Todo{Title: "streamed todo", Content: "from bidi stream"},
		},
			{
				Action: "update",
				Todo:   &v1.Todo{Name: seeded.GetName(), Completed: true},
				UpdateMask: &fieldmaskpb.FieldMask{
					Paths: []string{"completed"},
				},
			},
			{
				Action: "delete",
				Name:   seeded.GetName(),
			},
		},
	}

	if err := svc.SyncTodos(stream); err != nil {
		t.Fatalf("SyncTodos() error = %v", err)
	}
	if got := len(stream.events); got != 3 {
		t.Fatalf("SyncTodos() events len = %d, want 3", got)
	}
	if stream.events[0].GetAction() != "created" || stream.events[0].GetTodo().GetTitle() != "streamed todo" {
		t.Fatalf("SyncTodos() create event = %+v, want created todo", stream.events[0])
	}
	if stream.events[1].GetAction() != "updated" || !stream.events[1].GetTodo().GetCompleted() {
		t.Fatalf("SyncTodos() update event = %+v, want completed update", stream.events[1])
	}
	if stream.events[2].GetAction() != "deleted" || stream.events[2].GetTodo().GetName() != seeded.GetName() {
		t.Fatalf("SyncTodos() delete event = %+v, want deleted seeded id", stream.events[2])
	}

	// Events carry the reply the handler already built, so the server-assigned
	// timestamps survive. Round-tripping through a DO would zero them.
	for _, i := range []int{0, 1} {
		todo := stream.events[i].GetTodo()
		if todo.GetCreateTime() == nil || todo.GetCreateTime().AsTime().IsZero() {
			t.Errorf("event %d created_at = %v, want the server timestamp", i, todo.GetCreateTime())
		}
		if todo.GetUpdateTime() == nil || todo.GetUpdateTime().AsTime().IsZero() {
			t.Errorf("event %d updated_at = %v, want the server timestamp", i, todo.GetUpdateTime())
		}
	}
	for i, event := range stream.events {
		if event.GetEventTime() == nil || event.GetEventTime().AsTime().IsZero() {
			t.Errorf("event %d event_time = %v, want a timestamp", i, event.GetEventTime())
		}
	}
	// Direct service calls do not deduplicate repeated stream commands.
	request := &v1.SyncTodosRequest{Parent: "projects/default", Action: "create",
		Todo: &v1.Todo{Title: "repeat"}, RequestId: uuid.NewString()}
	repeated := &syncTodosStream{fakeServerStream: fakeServerStream{ctx: ctx},
		requests: []*v1.SyncTodosRequest{request, request}}
	if err := svc.SyncTodos(repeated); err != nil {
		t.Fatal(err)
	}
	if len(repeated.events) != 2 || repeated.events[0].GetTodo().GetName() == repeated.events[1].GetTodo().GetName() {
		t.Fatal("repeated Sync commands must create distinct resources")
	}

}

type fakeServerStream struct {
	ctx context.Context
}

func (s fakeServerStream) SetHeader(metadata.MD) error  { return nil }
func (s fakeServerStream) SendHeader(metadata.MD) error { return nil }
func (s fakeServerStream) SetTrailer(metadata.MD)       {}
func (s fakeServerStream) Context() context.Context     { return s.ctx }
func (s fakeServerStream) SendMsg(any) error            { return nil }
func (s fakeServerStream) RecvMsg(any) error            { return nil }

type watchTodosStream struct {
	onSend func(*v1.TodoEvent)
	fakeServerStream
	events []*v1.TodoEvent
}

func (s *watchTodosStream) Send(event *v1.TodoEvent) error {
	s.events = append(s.events, event)
	if s.onSend != nil {
		s.onSend(event)
	}
	return nil
}

type syncTodosStream struct {
	fakeServerStream
	requests []*v1.SyncTodosRequest
	events   []*v1.TodoEvent
}

func (s *syncTodosStream) Recv() (*v1.SyncTodosRequest, error) {
	if len(s.requests) == 0 {
		return nil, io.EOF
	}
	req := s.requests[0]
	s.requests = s.requests[1:]
	return req, nil
}

func (s *syncTodosStream) Send(event *v1.TodoEvent) error {
	s.events = append(s.events, event)
	return nil
}

type fakeTodoEvents struct {
	updates  int
	received []*biz.TodoEvent
}

func (e *fakeTodoEvents) Deliver(_ context.Context, event *biz.TodoEvent) error {
	e.received = append(e.received, event)
	return nil
}
func (*fakeTodoEvents) TodoCreated(context.Context, *biz.Todo) error         { return nil }
func (e *fakeTodoEvents) TodoUpdated(context.Context, *biz.TodoChange) error { e.updates++; return nil }
func (*fakeTodoEvents) TodoDeleted(context.Context, *biz.Todo) error         { return nil }
func (*fakeTodoEvents) Subscribe(*v1.ProjectName, filtering.Filter) (biz.TodoSubscription, error) {
	return &idleSubscription{done: make(chan struct{})}, nil
}

type idleSubscription struct{ done chan struct{} }

func (s *idleSubscription) Recv(ctx context.Context) (*biz.TodoEvent, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *idleSubscription) Done() <-chan struct{} { return s.done }
func (s *idleSubscription) Err() error            { return nil }
func (s *idleSubscription) Close()                { close(s.done) }

// scriptedWatchRepo injects a live event while the snapshot is being read.
// It tests the transport boundary without a database or broker.
type scriptedWatchRepo struct {
	biz.TodoRepo
	fakeTodoEvents
	sub        *scriptedSubscription
	subscribed bool
	todo       *biz.Todo
}

func (u *scriptedWatchRepo) Subscribe(*v1.ProjectName, filtering.Filter) (biz.TodoSubscription, error) {
	u.subscribed = true
	return u.sub, nil
}
func (u *scriptedWatchRepo) ListTodos(context.Context, ...biz.ListOption) ([]*biz.Todo, *pagination.Cursor, error) {
	if !u.subscribed {
		return nil, nil, errors.New("snapshot read before subscription")
	}
	after := *u.todo
	after.Completed = true
	u.sub.events = append(u.sub.events, &biz.TodoEvent{ID: "live-event", Action: "updated", Time: time.Now(), Before: u.todo, After: &after})
	return []*biz.Todo{u.todo}, nil, nil
}

type scriptedSubscription struct {
	events []*biz.TodoEvent
	done   chan struct{}
	closed bool
}

func (s *scriptedSubscription) Recv(context.Context) (*biz.TodoEvent, error) {
	if len(s.events) == 0 {
		return nil, context.Canceled
	}
	e := s.events[0]
	s.events = s.events[1:]
	return e, nil
}
func (s *scriptedSubscription) Done() <-chan struct{} { return s.done }
func (s *scriptedSubscription) Err() error            { return biz.ErrTodoWatchOverflow }
func (s *scriptedSubscription) Close()                { s.closed = true }
func TestWatchIncludesEventsArrivingDuringSnapshot(t *testing.T) {
	sub := &scriptedSubscription{done: make(chan struct{})}
	repo := &scriptedWatchRepo{sub: sub, todo: &biz.Todo{Project: "default", ID: uuid.New(), Title: "initial", CreatedAt: time.Now(), UpdatedAt: time.Now()}}
	svc := NewTodoService(biz.NewUsecase(repo, repo, repo, testTransaction{}, nil, slog.Default()))
	stream := &watchTodosStream{fakeServerStream: fakeServerStream{ctx: context.Background()}}
	err := svc.WatchTodos(&v1.WatchTodosRequest{Parent: "projects/default"}, stream)
	if !errors.Is(err, context.Canceled) || !sub.closed {
		t.Fatalf("watch termination: %v closed=%v", err, sub.closed)
	}
	if len(stream.events) != 2 || stream.events[0].Action != "snapshot" || stream.events[1].Action != "updated" || stream.events[1].EventId != "live-event" || !stream.events[1].Todo.Completed {
		t.Fatalf("events: %v", stream.events)
	}
}

type blockedWatchStream struct {
	fakeServerStream
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (s *blockedWatchStream) Send(*v1.TodoEvent) error {
	close(s.started)
	defer close(s.finished)
	<-s.release
	return context.Canceled
}
func TestWatchOverflowInterruptsBlockedSend(t *testing.T) {
	subscription := &scriptedSubscription{done: make(chan struct{})}
	stream := &blockedWatchStream{fakeServerStream: fakeServerStream{ctx: context.Background()}, started: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- streamio.New(stream, 10*time.Second).Send(subscription, &v1.TodoEvent{}) }()
	select {
	case <-stream.started:
	case <-time.After(time.Second):
		t.Fatal("Send did not start")
	}
	close(subscription.done)
	select {
	case err := <-result:
		if !errors.Is(err, biz.ErrTodoWatchOverflow) {
			t.Fatalf("overflow error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("overflow did not interrupt blocked Send")
	}
	// Returning from a real gRPC handler cancels its Send; emulate it here.
	close(stream.release)
	<-stream.finished
}

func TestTodoEventHandlers(t *testing.T) {
	now := time.Now().UTC()
	before := &biz.Todo{Project: "default", ID: uuid.New(), Title: "task", Content: "old", Completed: true, Status: biz.TodoStatusActive, CreatedAt: now, UpdatedAt: now}
	after := *before
	after.Content, after.Completed = "", false
	var logs bytes.Buffer
	svc := NewTodoService(nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, tc := range []struct {
		payload proto.Message
		action  string
	}{
		{&v1.TodoCreatedEvent{Id: "create", EventTime: timestamppb.New(now), Todo: convertTodoReply(before)}, "created"},
		{&v1.TodoUpdatedEvent{Id: "update", EventTime: timestamppb.New(now), Before: convertTodoReply(before), After: convertTodoReply(&after)}, "updated"},
		{&v1.TodoDeletedEvent{Id: "delete", EventTime: timestamppb.New(now), Before: convertTodoReply(before)}, "deleted"},
	} {
		var err error
		switch e := tc.payload.(type) {
		case *v1.TodoCreatedEvent:
			err = svc.DoSomethingOnTodoCreated(context.Background(), e)
		case *v1.TodoUpdatedEvent:
			err = svc.DoSomethingOnTodoUpdated(context.Background(), e)
		case *v1.TodoDeletedEvent:
			err = svc.DoSomethingOnTodoDeleted(context.Background(), e)
		}
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), tc.action) || !strings.Contains(logs.String(), before.ID.String()) {
			t.Fatalf("missing consumer log: %s", logs.String())
		}
		logs.Reset()
	}
}
func TestTodoEventLoggingDoesNotValidate(t *testing.T) {
	now := time.Now().UTC()
	state := convertTodoReply(&biz.Todo{Project: "default", ID: uuid.New(), Status: biz.TodoStatusActive, CreatedAt: now, UpdatedAt: now})
	valid := &v1.TodoCreatedEvent{Id: uuid.NewString(), EventTime: timestamppb.New(now), Todo: state}
	var logs bytes.Buffer
	svc := NewTodoService(nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, mutate := range []func(*v1.TodoCreatedEvent){
		func(e *v1.TodoCreatedEvent) { e.EventTime = nil },
		func(e *v1.TodoCreatedEvent) { e.Id = "" },
		func(e *v1.TodoCreatedEvent) { e.Todo = nil },
		func(e *v1.TodoCreatedEvent) { e.Todo.Name = "invalid" },
		func(e *v1.TodoCreatedEvent) { e.Todo.CreateTime = nil },
		func(e *v1.TodoCreatedEvent) { e.Todo.State = v1.Todo_DELETED },
	} {
		payload := proto.Clone(valid).(*v1.TodoCreatedEvent)
		mutate(payload)
		if err := svc.DoSomethingOnTodoCreated(context.Background(), payload); err != nil {
			t.Fatal("consumer unexpectedly validated event")
		}
	}
	other := proto.Clone(state).(*v1.Todo)
	other.Name = "projects/other/todos/" + uuid.NewString()
	if err := svc.DoSomethingOnTodoUpdated(context.Background(), &v1.TodoUpdatedEvent{Id: "cross-parent", EventTime: timestamppb.New(now), Before: state, After: other}); err != nil {
		t.Fatal("consumer unexpectedly validated parent")
	}
	if err := svc.DoSomethingOnTodoDeleted(context.Background(), &v1.TodoDeletedEvent{Id: "missing", EventTime: timestamppb.New(now)}); err != nil {
		t.Fatal("consumer unexpectedly required snapshot")
	}
	if err := svc.DoSomethingOnTodoCreated(context.Background(), nil); err != nil {
		t.Fatal("consumer rejected nil event")
	}
}

type testTransaction struct{}

func (testTransaction) ExecTx(ctx context.Context, fn func(context.Context) error, _ ...idem.TxOption) error {
	return fn(ctx)
}

func TestAIPUpdateMasks(t *testing.T) {
	events := &fakeTodoEvents{}
	svc := NewTodoService(biz.NewUsecase(newFakeTodoRepo(), events, events, testTransaction{}, nil, slog.Default()))
	ctx := context.Background()
	created, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "original", Content: "keep", Completed: true}})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: created.Name, Title: "changed"}})
	if err != nil || updated.Title != "changed" || updated.Content != "keep" || !updated.Completed {
		t.Fatalf("implicit mask: %v %v", updated, err)
	}
	for _, paths := range [][]string{{}, {"create_time", "update_time", "state"}} {
		got, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: created.Name, Title: "ignored"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}})
		if err != nil || !proto.Equal(got, updated) {
			t.Fatalf("no-op changed record: %v %v", got, err)
		}
	}
	if events.updates != 1 {
		t.Fatalf("no-op emitted an event: %d updates", events.updates)
	}
	cleared, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: created.Name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"content", "completed"}}})
	if err != nil || cleared.Content != "" || cleared.Completed || cleared.Title != "changed" {
		t.Fatalf("explicit zero values: %v %v", cleared, err)
	}
	for _, paths := range [][]string{{"title"}, {"*"}, {}, {"create_time"}} {
		req := &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: created.Name, Title: "selected", Content: "ignored", Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths}}
		original := proto.Clone(req)
		got, err := svc.UpdateTodo(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(req, original) {
			t.Fatal("UpdateTodo mutated the original request")
		}
		if len(paths) == 1 && paths[0] == "title" && (got.Content != "" || got.Completed) {
			t.Fatal("unselected fields changed")
		}
		if len(paths) == 1 && paths[0] == "*" && (got.Title != "selected" || got.Content != "ignored" || !got.Completed) {
			t.Fatal("full replacement lost fields")
		}
	}
	for _, req := range []*v1.UpdateTodoRequest{nil, {}, {Todo: &v1.Todo{Name: created.Name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"missing"}}}} {
		if _, err := svc.UpdateTodo(ctx, req); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("invalid update: %v", err)
		}
	}

}

func TestAIPPageSize(t *testing.T) {
	svc := newTestTodoService()
	ctx := context.Background()
	for range 101 {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "page"}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		size int32
		want int
	}{{0, 20}, {1000, 100}} {
		page, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: tc.size})
		if err != nil || len(page.Todos) != tc.want || page.NextPageToken == "" {
			t.Fatalf("page size %d: %v %v", tc.size, page, err)
		}
		next, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: tc.size, PageToken: page.NextPageToken})
		if err != nil || len(next.Todos) == 0 {
			t.Fatalf("next page: %v %v", next, err)
		}
	}
}

func TestAIPListParsing(t *testing.T) {
	req := &v1.ListTodosRequest{Parent: "projects/default", Filter: `completed`, OrderBy: "create_time desc"}
	before := proto.Clone(req)
	list, err := aip.Parse(req)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(before, req) || list.Page.Size != 20 || !list.Page.Cursor.IsZero() || list.OrderBy.Fields[0].Path != "create_time" {
		t.Fatalf("unexpected result or mutated request: %+v, %v", list, req)
	}
	if _, ok := aip.FromContext(context.Background()); ok {
		t.Fatal("unexpected context result")
	}
	if _, ok := aip.FromContext(aip.NewContext(context.Background(), nil)); ok {
		t.Fatal("nil context result")
	}
	if got, ok := aip.FromContext(aip.NewContext(context.Background(), list)); !ok || got != list {
		t.Fatal("context roundtrip")
	}
	if list.NextPageToken(nil) != "" {
		t.Fatal("full final page must not produce a token")
	}
	next := proto.Clone(req).(*v1.ListTodosRequest)
	cursor := pagination.NewCursor("2026-01-01T00:00:00Z", uuid.NewString())
	next.PageToken = list.NextPageToken(cursor)
	next.PageSize = 5
	parsed, err := aip.Parse(next)
	if err != nil || !reflect.DeepEqual(parsed.Page.Cursor, cursor) || parsed.Page.Size != 5 {
		t.Fatalf("next page: %+v %v", parsed, err)
	}
	watchPage, err := aip.Parse(&v1.WatchTodosRequest{Parent: req.Parent, Filter: req.Filter, OrderBy: req.OrderBy, PageToken: next.PageToken})
	if err != nil || !reflect.DeepEqual(watchPage.Page.Cursor, cursor) {
		t.Fatalf("list cursor for watch snapshot: %+v %v", watchPage, err)
	}
	for _, change := range []func(*v1.ListTodosRequest){
		func(r *v1.ListTodosRequest) { r.Filter = `NOT completed` },
		func(r *v1.ListTodosRequest) { r.OrderBy = "title" },
		func(r *v1.ListTodosRequest) { r.Parent = "projects/other" },
	} {
		changed := proto.Clone(next).(*v1.ListTodosRequest)
		change(changed)
		if _, err := aip.Parse(changed); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("changed query: %v", err)
		}
	}
	for _, r := range []*v1.ListTodosRequest{nil, {PageSize: -1}, {PageToken: "broken"}, {Filter: `missing = true`},
		{Filter: `completed = "abc"`}, {OrderBy: "content"},
	} {
		if _, err := aip.Parse(r); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("invalid request %v: %v", r, err)
		}
	}
	token, err := einridepagination.ParsePageToken(req)
	if err != nil {
		t.Fatal(err)
	}
	token.Offset = 20
	old := proto.Clone(req).(*v1.ListTodosRequest)
	old.PageToken = token.String()
	if _, err := aip.Parse(old); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("legacy offset token: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(next.PageToken)
	if err != nil {
		t.Fatal(err)
	}
	old.PageToken = base64.RawURLEncoding.EncodeToString(bytes.Replace(raw, []byte(`"v":2`), []byte(`"v":1`), 1))
	if _, err := aip.Parse(old); !kratoserrors.IsBadRequest(err) {
		t.Fatalf("legacy cursor token: %v", err)
	}
	watch, err := aip.Parse(&v1.WatchTodosRequest{Parent: "projects/default", PageSize: 1000, Filter: `title:"bug"`})
	if err != nil || watch.Page.Size != 100 {
		t.Fatalf("watch: %+v %v", watch, err)
	}
}

// Dynamic descriptors let this existing test file exercise invalid annotation
// policies without adding test-only proto definitions to the public API.
type dynamicListRequest struct{ *dynamicpb.Message }

func (r dynamicListRequest) GetPageSize() int32   { return 0 }
func (r dynamicListRequest) GetPageToken() string { return "" }
func (r dynamicListRequest) GetFilter() string    { return "" }
func (r dynamicListRequest) GetOrderBy() string   { return "" }

func TestAIPListAnnotationErrors(t *testing.T) {
	for name, change := range map[string]func(*descriptorpb.DescriptorProto){
		"missing filtering": func(m *descriptorpb.DescriptorProto) {
			proto.ClearExtension(listTestField(m, "filter").Options, aippb.E_Filtering)
		},
		"unknown resource": func(m *descriptorpb.DescriptorProto) {
			proto.SetExtension(listTestField(m, "filter").Options, aippb.E_Filtering, &aippb.FieldsRule{Resource: "missing.Resource", Fields: []string{"title"}})
		},
		"unknown path": func(m *descriptorpb.DescriptorProto) {
			proto.SetExtension(listTestField(m, "order_by").Options, aippb.E_Ordering, &aippb.FieldsRule{Resource: "todo.v1.Todo", Fields: []string{"missing"}})
		},
		"duplicate path": func(m *descriptorpb.DescriptorProto) {
			proto.SetExtension(listTestField(m, "order_by").Options, aippb.E_Ordering, &aippb.FieldsRule{Resource: "todo.v1.Todo", Fields: []string{"title", "title"}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			file := protodesc.ToFileDescriptorProto(v1.File_todo_v1_todo_proto)
			for _, message := range file.MessageType {
				if message.GetName() == "ListTodosRequest" {
					change(message)
				}
			}
			descriptor, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
			if err != nil {
				t.Fatal(err)
			}
			request := dynamicListRequest{dynamicpb.NewMessage(descriptor.Messages().ByName(protoreflect.Name("ListTodosRequest")))}
			if _, err := aip.Parse(request); !kratoserrors.IsInternalServer(err) {
				t.Fatalf("configuration error = %v", err)
			}
		})
	}
}

func TestTodoListExactFinalPage(t *testing.T) {
	svc := newTestTodoService()
	ctx := context.Background()
	for range 4 {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/default", Todo: &v1.Todo{Title: "page"}}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if first.NextPageToken == "" {
		t.Fatal("missing next page")
	}
	last, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", PageSize: 2, PageToken: first.NextPageToken})
	if err != nil || len(last.GetTodos()) != 2 || last.GetNextPageToken() != "" {
		t.Fatalf("last page: %v %v", last, err)
	}
	for _, filter := range []string{`title`, `create_time > "not-a-time"`} {
		if _, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/default", Filter: filter}); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("unsupported filter %q: %v", filter, err)
		}
	}
}

func listTestField(m *descriptorpb.DescriptorProto, name string) *descriptorpb.FieldDescriptorProto {
	for _, field := range m.Field {
		if field.GetName() == name {
			return field
		}
	}
	panic("missing list test field")
}

func TestTodoParentServiceContract(t *testing.T) {
	svc := newTestTodoService()
	ctx := context.Background()
	for _, parent := range []string{"", "projects/", "projects/a/b", "other/default"} {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: parent, Todo: &v1.Todo{Title: "test"}}); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("parent %q: %v", parent, err)
		}
		if _, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: parent}); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("list parent %q: %v", parent, err)
		}
	}
	created, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/alpha", Todo: &v1.Todo{Title: "original"}})
	if err != nil {
		t.Fatal(err)
	}
	name, err := v1.ParseTodoName(created.Name)
	if err != nil || name.Project != "alpha" {
		t.Fatalf("created name: %s %v", created.Name, err)
	}
	wrongName := "projects/beta/todos/" + name.Todo
	if _, err := svc.GetTodo(ctx, &v1.GetTodoRequest{Name: wrongName}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent get: %v", err)
	}
	if _, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: wrongName, Title: "changed"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title"}}}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent update: %v", err)
	}
	if _, err := svc.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: wrongName}); !kratoserrors.IsNotFound(err) {
		t.Fatalf("cross-parent delete: %v", err)
	}
	list, err := svc.ListTodos(ctx, &v1.ListTodosRequest{Parent: "projects/beta"})
	if err != nil || len(list.GetTodos()) != 0 {
		t.Fatalf("cross-parent list: %v %v", list, err)
	}
}

func TestResourceNameRoundTrip(t *testing.T) {
	id := uuid.New()
	for _, project := range []string{"default", "a", "project-123", strings.Repeat("a", 63)} {
		parent := "projects/" + project
		reply := convertTodoReply(&biz.Todo{Project: project, ID: id})
		got, err := v1.ParseTodoName(reply.Name)
		if err != nil || (&v1.ProjectName{Project: got.Project}).String() != parent || got.Todo != id.String() {
			t.Fatalf("roundtrip %q: %q %v %v", reply.Name, (&v1.ProjectName{Project: got.Project}).String(), got.Todo, err)
		}
	}
	for _, parent := range []string{"", "/projects/default", "//todo.lwbio.com/projects/default", "projects/default/", "projects//default", "projects/{default}", "projects/*", "projects/Default", "projects/" + strings.Repeat("a", 64)} {
		if name, err := v1.ParseProjectName(parent); err == nil && validProjectName(name, false) {
			t.Fatalf("invalid parent accepted: %q", parent)
		}
	}
	name := "projects/default/todos/" + id.String()
	for _, invalid := range []string{"", "/" + name, "//todo.lwbio.com/" + name, name + "/", name + "/extra", "projects/default/tasks/" + id.String(), "projects/{default}/todos/" + id.String(), "projects/default/todos/{" + id.String() + "}", "projects/default/todos/*", "projects/default/todos/" + uuid.Nil.String()} {
		if name, err := v1.ParseTodoName(invalid); err == nil && validTodoName(name) {
			t.Fatalf("invalid name accepted: %q", invalid)
		}
	}
}

func testProjectName(value string) *v1.ProjectName {
	name, err := v1.ParseProjectName(value)
	if err != nil {
		panic(err)
	}
	return name
}

func TestListTodosAcrossProjects(t *testing.T) {
	svc := newTestTodoService()
	ctx := context.Background()
	for _, parent := range []string{"projects/zeta", "projects/alpha", "projects/alpha"} {
		if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: parent, Todo: &v1.Todo{Title: "task"}}); err != nil {
			t.Fatal(err)
		}
	}
	req := &v1.ListTodosRequest{Parent: "projects/-", PageSize: 1}
	first, err := svc.ListTodos(ctx, req)
	if err != nil || len(first.GetTodos()) != 1 || first.NextPageToken == "" {
		t.Fatalf("%v %v", first, err)
	}
	if !strings.HasPrefix(first.Todos[0].Name, "projects/alpha/todos/") {
		t.Fatal(first)
	}
	parsed, err := aip.Parse(&v1.ListTodosRequest{Parent: "projects/-", PageToken: first.NextPageToken})
	if err != nil || len(parsed.Page.Cursor.Values()) != 2 || parsed.Page.Cursor.Values()[0] != "alpha" {
		t.Fatalf("%+v %v", parsed, err)
	}
	for _, changed := range []*v1.ListTodosRequest{
		{Parent: "projects/alpha", PageToken: first.NextPageToken},
		{Parent: "projects/-", Filter: "completed=true", PageToken: first.NextPageToken},
		{Parent: "projects/-", OrderBy: "name"},
	} {
		if _, err := svc.ListTodos(ctx, changed); err == nil {
			t.Fatalf("accepted changed query: %v", changed)
		}
	}
	req.PageToken = first.NextPageToken
	req.PageSize = 2
	next, err := svc.ListTodos(ctx, req)
	if err != nil || len(next.GetTodos()) != 2 || next.NextPageToken != "" {
		t.Fatalf("%v %v", next, err)
	}
	if next.Todos[0].Name == first.Todos[0].Name || !strings.HasPrefix(next.Todos[1].Name, "projects/zeta/todos/") {
		t.Fatal(next)
	}
	name := "projects/-/todos/" + uuid.NewString()
	if _, err := svc.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: "projects/-", Todo: &v1.Todo{Title: "no"}}); err == nil {
		t.Fatal("wildcard create")
	}
	if _, err := svc.GetTodo(ctx, &v1.GetTodoRequest{Name: name}); err == nil {
		t.Fatal("wildcard get")
	}
	if _, err := svc.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: name}); err == nil {
		t.Fatal("wildcard delete")
	}
	if _, err := svc.UpdateTodo(ctx, &v1.UpdateTodoRequest{Todo: &v1.Todo{Name: name}}); err == nil {
		t.Fatal("wildcard update")
	}
	if err := svc.WatchTodos(&v1.WatchTodosRequest{Parent: "projects/-"}, &watchTodosStream{fakeServerStream: fakeServerStream{ctx: ctx}}); err == nil {
		t.Fatal("wildcard watch")
	}
}

func TestTodoListInternalFields(t *testing.T) {
	req := &v1.ListTodosRequest{Parent: "projects/default", Filter: `create_time >= "2026-01-01T00:00:00Z"`, OrderBy: "update_time desc"}
	original := proto.Clone(req)
	list, err := parseTodoList(req)
	if err != nil {
		t.Fatal(err)
	}
	if list.OrderBy.Fields[0].Path != "updated_at" || !proto.Equal(original, req) {
		t.Fatal("field translation mutated request or failed")
	}
	if _, err := filterexpr.Compile(list.Filter, map[string]string{"created_at": "time"}); err != nil {
		t.Fatal(err)
	}
	for _, req := range []*v1.ListTodosRequest{
		{Filter: `name="projects/default/todos/example"`}, {OrderBy: "name"},
	} {
		if _, err := parseTodoList(req); !kratoserrors.IsBadRequest(err) {
			t.Fatalf("name accepted: %v", err)
		}
	}
}
