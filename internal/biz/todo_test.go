package biz

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"github.com/google/uuid"
)

type writeRepo struct {
	TodoRepo
	before, after *Todo
	err           error
	committed     bool
	checkContext  func(context.Context)
	saveErr       error
}

func (r *writeRepo) CreateTodo(ctx context.Context, todo *Todo) error {
	if r.checkContext != nil {
		r.checkContext(ctx)
	}
	if r.err == nil {
		*todo = *r.after
	}
	return r.err
}
func (r *writeRepo) UpdateTodo(ctx context.Context, todo *Todo, _ []string) error {
	if r.checkContext != nil {
		r.checkContext(ctx)
	}
	if r.err == nil {
		*todo = *r.after
	}
	return r.err
}
func (r *writeRepo) DeleteTodo(ctx context.Context, _ *v1.TodoName) error {
	if r.checkContext != nil {
		r.checkContext(ctx)
	}
	return r.err
}

type eventSpy struct {
	TodoEvents
	repo   *writeRepo
	events []*TodoEvent
	err    error
	t      *testing.T
}

func (s *eventSpy) Publish(ctx context.Context, event *TodoEvent) error {
	if !s.repo.committed {
		s.t.Fatal("event published before commit")
	}
	if ctx.Err() != nil {
		s.t.Fatal("publish inherited disconnected caller cancellation")
	}
	s.events = append(s.events, event)
	return s.err
}
func TestTodoMutationPublication(t *testing.T) {
	for _, action := range []string{"created", "updated", "deleted"} {
		for _, failure := range []string{"none", "storage", "publish", "commit"} {
			t.Run(action+"/"+failure, func(t *testing.T) {
				before := &Todo{Project: "default", ID: uuid.New(), Title: "before", Status: TodoStatusActive}
				after := *before
				after.Title = "after"
				if action == "deleted" {
					after.Status = TodoStatusDeleted
				}
				repo := &writeRepo{before: before, after: &after}
				spy := &eventSpy{repo: repo, t: t}
				if failure == "storage" {
					repo.err = ErrTodoNotFound
				}
				if failure == "publish" {
					spy.err = errors.New("broker unavailable")
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				tx := transactionFunc(func(ctx context.Context, fn func(context.Context) error) error {
					if err := fn(ctx); err != nil {
						return err
					}
					if failure == "commit" {
						return ErrTodoStorageFailure
					}
					repo.committed = true
					cancel() // Client disconnects after commit, before notification.
					return nil
				})
				uc := NewUsecase(repo, spy, spy, tx, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
				var err error
				switch action {
				case "created":
					err = uc.CreateTodo(ctx, testProjectName("projects/default"), &after)
				case "updated":
					err = uc.UpdateTodo(ctx, &after, []string{"title"})
				case "deleted":
					err = uc.DeleteTodo(ctx, &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (after.ID).String()})
				}
				if failure == "storage" || failure == "commit" {
					want := repo.err
					if failure == "commit" {
						want = ErrTodoStorageFailure
					}
					if !errors.Is(err, want) || len(spy.events) != 0 {
						t.Fatalf("failed write emitted event: %v", err)
					}
					return
				}
				if err != nil || len(spy.events) != 1 {
					t.Fatalf("committed write: err=%v events=%d", err, len(spy.events))
				}
				event := spy.events[0]
				snapshot := event.After
				if action == "deleted" {
					snapshot = event.Before
				}
				if event.Action != action || snapshot == nil || snapshot.ID != after.ID {
					t.Fatalf("invalid event %+v", event)
				}
				if action != "created" && event.Before != before {
					t.Fatal("missing before image")
				}
			})
		}
	}
}

func (s *eventSpy) TodoCreated(ctx context.Context, todo *Todo) error {
	return s.Publish(ctx, &TodoEvent{Action: "created", After: todo})
}
func (s *eventSpy) TodoUpdated(ctx context.Context, change *TodoChange) error {
	return s.Publish(ctx, &TodoEvent{Action: "updated", Before: change.Before, After: change.After})
}
func (s *eventSpy) TodoDeleted(ctx context.Context, todo *Todo) error {
	return s.Publish(ctx, &TodoEvent{Action: "deleted", Before: todo})
}

func (r *writeRepo) GetTodo(ctx context.Context, _ *v1.TodoName) (*Todo, error) {
	if r.checkContext != nil {
		r.checkContext(ctx)
	}
	return r.before, r.err
}

type replayRepo struct {
	TodoRepo
	result *TodoChange
	err    error
}

func (r replayRepo) ExecTx(_ context.Context, _ func(context.Context) error, opts ...idem.TxOption) error {
	var options idem.TxOptions
	for _, opt := range opts {
		opt(&options)
	}
	if r.err != nil {
		return r.err
	}
	if options.Result != nil {
		*options.Result.(*Todo) = *r.result.After
	}
	return idem.ErrIdempotencyReplayed
}
func TestTodoReplaySkipsStorageAndPublication(t *testing.T) {
	stored := &Todo{Project: "default", ID: uuid.New(), Title: "original", Status: TodoStatusActive}
	for _, action := range []string{"created", "updated", "deleted"} {
		t.Run(action, func(t *testing.T) {
			// Nil dependencies deliberately panic if a replay accesses storage or publishing.
			uc := NewUsecase(nil, nil, nil, replayRepo{result: &TodoChange{After: stored}}, nil, slog.Default())
			opts := idem.WithRequest(idem.Request{Operation: action, ID: uuid.NewString(), Fingerprint: "saved"})
			switch action {
			case "created":
				result := &Todo{Title: "original"}
				err := uc.CreateTodo(context.Background(), testProjectName("projects/default"), result, opts)
				if err != nil || *result != *stored {
					t.Fatalf("create replay: %v %v", result, err)
				}
			case "updated":
				result := &Todo{Project: "default", ID: stored.ID}
				err := uc.UpdateTodo(context.Background(), result, []string{"title"}, opts)
				if err != nil || *result != *stored {
					t.Fatalf("update replay: %v %v", result, err)
				}
			case "deleted":
				if err := uc.DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (stored.ID).String()}, opts); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

type transactionFunc func(context.Context, func(context.Context) error) error

func (f transactionFunc) ExecTx(ctx context.Context, fn func(context.Context) error, _ ...idem.TxOption) error {
	return f(ctx, fn)
}

func TestTodoTransactionContext(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		for _, action := range []string{"created", "updated", "deleted"} {
			t.Run(action+"/keyed="+fmt.Sprint(keyed), func(t *testing.T) {
				type txKey struct{}
				todo := &Todo{Project: "default", ID: uuid.New(), Title: "example", Status: TodoStatusActive}
				calls := 0
				repo := &writeRepo{before: todo, after: todo, checkContext: func(ctx context.Context) {
					calls++
					if ctx.Value(txKey{}) != true {
						t.Fatal("repository did not receive transaction context")
					}
				}}
				spy := &eventSpy{repo: repo, t: t}
				tx := transactionFunc(func(ctx context.Context, fn func(context.Context) error) error {
					err := fn(context.WithValue(ctx, txKey{}, true))
					if err == nil && keyed {
						err = repo.saveErr
					}
					repo.committed = err == nil
					return err
				})
				uc := NewUsecase(repo, spy, spy, tx, nil, slog.Default())
				var opts []idem.WriteOption
				if keyed {
					opts = []idem.WriteOption{idem.WithRequest(idem.Request{Operation: action, ID: uuid.NewString(), Fingerprint: "request"})}
				}
				var err error
				switch action {
				case "created":
					err = uc.CreateTodo(context.Background(), testProjectName("projects/default"), todo, opts...)
				case "updated":
					err = uc.UpdateTodo(context.Background(), todo, []string{"title"}, opts...)
				case "deleted":
					err = uc.DeleteTodo(context.Background(), &v1.TodoName{Project: testProjectName("projects/default").Project, Todo: (todo.ID).String()}, opts...)
				}
				want := 1
				if action != "created" {
					want++
				}
				if err != nil || calls != want || len(spy.events) != 1 {
					t.Fatalf("calls=%d events=%d err=%v", calls, len(spy.events), err)
				}
				if keyed {
					repo.committed = false
					repo.saveErr = ErrTodoStorageFailure
					if err := uc.CreateTodo(context.Background(), testProjectName("projects/default"), todo, opts...); !errors.Is(err, repo.saveErr) || len(spy.events) != 1 {
						t.Fatalf("save failure published: events=%d err=%v", len(spy.events), err)
					}
				}
			})
		}
	}
}

func TestTodoCommitFailureDoesNotFillCaller(t *testing.T) {
	stored := &Todo{Project: "alpha", ID: uuid.New(), Title: "stored"}
	repo := &writeRepo{after: stored}
	tx := transactionFunc(func(ctx context.Context, fn func(context.Context) error) error {
		if err := fn(ctx); err != nil {
			return err
		}
		return ErrTodoStorageFailure
	})
	uc := NewUsecase(repo, nil, nil, tx, nil, slog.Default())
	caller := &Todo{Title: "input"}
	before := *caller
	if err := uc.CreateTodo(context.Background(), testProjectName("projects/alpha"), caller); !errors.Is(err, ErrTodoStorageFailure) {
		t.Fatal(err)
	}
	if *caller != before {
		t.Fatalf("failed commit filled caller: %+v", caller)
	}
}

func testProjectName(value string) *v1.ProjectName {
	name, err := v1.ParseProjectName(value)
	if err != nil {
		panic(err)
	}
	return name
}

func TestNilResourceNameArguments(t *testing.T) {
	uc := &Usecase{}
	ctx := context.Background()
	if _, err := uc.GetTodo(ctx, nil); !errors.Is(err, ErrTodoInvalidArgument) {
		t.Fatalf("GetTodo(nil): %v", err)
	}
	if _, _, err := uc.ListTodos(ctx, nil); !errors.Is(err, ErrTodoInvalidArgument) {
		t.Fatalf("ListTodos(nil): %v", err)
	}
	if err := uc.CreateTodo(ctx, nil, &Todo{}); !errors.Is(err, ErrTodoInvalidArgument) {
		t.Fatalf("CreateTodo(nil): %v", err)
	}
	if err := uc.DeleteTodo(ctx, nil); !errors.Is(err, ErrTodoInvalidArgument) {
		t.Fatalf("DeleteTodo(nil): %v", err)
	}
}

func TestListPageIsolation(t *testing.T) {
	values := []string{"anchor"}
	page := pagination.Page{Size: 20, Cursor: pagination.NewCursor(values...)}
	values[0] = "changed"
	var first, second ListOptions
	option := ListPage(page)
	option(&first)
	first.Page.Cursor.Values()[0] = "changed"
	first.Page.Size = 1
	option(&second)
	if second.Page.Size != 20 || second.Page.Cursor.Values()[0] != "anchor" {
		t.Fatal("list options shared mutable pagination state")
	}
}
