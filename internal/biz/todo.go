package biz

import (
	"context"
	stderrors "errors"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	filterexpr "github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"github.com/google/uuid"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
)

// TodoStatus is the lifecycle state of a todo. Values match the api enum so
// the two can be mapped without a lookup table.
type TodoStatus int32

const (
	// TodoStatusUnspecified is the zero value; it is never persisted.
	TodoStatusUnspecified TodoStatus = 0
	// TodoStatusActive marks a live todo.
	TodoStatusActive TodoStatus = 1
	// TodoStatusDeleted marks a soft-deleted todo. The record is retained but
	// hidden from reads.
	TodoStatusDeleted TodoStatus = 2
)

// Todo is a Todo model.
type Todo struct {
	Project   string
	ID        uuid.UUID
	Title     string
	Content   string
	Completed bool
	Status    TodoStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// TodoChange pairs a pre-write snapshot with the resulting domain state.
// Pre-write reads and writes share the transaction, with or without a request ID.
type TodoChange struct {
	Before, After *Todo
}

// TodoEvent is a domain event, independent of the broker wire representation.
type TodoEvent struct {
	ID     string    `json:"id"`
	Action string    `json:"action"`
	Time   time.Time `json:"time"`
	Before *Todo     `json:"before,omitempty"`
	After  *Todo     `json:"after,omitempty"`
}

func (uc *Usecase) GetTodo(ctx context.Context, name *v1.TodoName) (*Todo, error) {
	if name == nil || name.Validate() != nil || name.Project == "-" {
		return nil, ErrTodoInvalidArgument
	}
	todo, err := uc.repo.GetTodo(ctx, name)
	if err != nil {
		return nil, err
	}
	if todo.Status != TodoStatusActive {
		return nil, ErrTodoNotFound
	}
	return todo, nil
}

func (uc *Usecase) ListTodos(ctx context.Context, parent *v1.ProjectName, opts ...ListOption) ([]*Todo, *pagination.Cursor, error) {
	if parent == nil || parent.Validate() != nil {
		return nil, nil, ErrTodoInvalidArgument
	}
	options := ResolveListOptions(opts...)
	filter, err := filterexpr.WithIntEquals(options.Filter, "status", int64(TodoStatusActive))
	if err != nil {
		return nil, nil, ErrTodoInvalidArgument
	}
	options.Filter = filter
	if parent.Project == "-" {
		if len(options.OrderBy.Fields) != 0 {
			return nil, nil, ErrTodoInvalidArgument
		}
		options.OrderBy = ordering.OrderBy{Fields: []ordering.Field{{Path: "project"}, {Path: "id"}}}
	} else {
		filter, err := filterexpr.WithStringEquals(options.Filter, "project", parent.Project)
		if err != nil {
			return nil, nil, ErrTodoInvalidArgument
		}
		options.Filter = filter
	}
	return uc.repo.ListTodos(ctx, ListFilter(options.Filter), ListOrderBy(options.OrderBy), ListPage(options.Page))
}

// CreateTodo fills the caller's object only after a successful commit or replay.
func (uc *Usecase) CreateTodo(
	ctx context.Context,
	parent *v1.ProjectName,
	todo *Todo,
	opts ...idem.WriteOption,
) (err error) {
	if parent == nil || parent.Validate() != nil || parent.Project == "-" || todo == nil {
		return ErrTodoInvalidArgument
	}
	request := idem.ResolveRequest(ctx, opts...)
	if uc.tx == nil {
		return ErrTodoStorageFailure
	}
	created := *todo
	created.Status = TodoStatusActive
	created.Project = parent.Project
	replay := false
	err = uc.tx.ExecTx(
		ctx, func(ctx context.Context) error {
			return uc.repo.CreateTodo(ctx, &created)
		},
		idem.WithIdempotency(request, &created),
	)
	replay = stderrors.Is(err, idem.ErrIdempotencyReplayed)
	if replay {
		if created.Project != parent.Project || created.ID == uuid.Nil {
			return idem.ErrConflict
		}
		err = nil
	}
	if err != nil {
		return err
	}
	*todo = created
	if !replay {
		uc.publish(ctx, "created", &v1.TodoName{Project: parent.Project, Todo: created.ID.String()}, func(ctx context.Context) error { return uc.pub.TodoCreated(ctx, &created) })
	}
	return nil
}

// UpdateTodo applies only explicit fields. Empty fields read without modifying.
func (uc *Usecase) UpdateTodo(ctx context.Context, todo *Todo, fields []string, opts ...idem.WriteOption) (err error) {
	if todo == nil || todo.Project == "" || todo.ID == uuid.Nil {
		return ErrTodoInvalidArgument
	}
	name := &v1.TodoName{Project: todo.Project, Todo: todo.ID.String()}
	if name.Validate() != nil || name.Project == "-" {
		return ErrTodoInvalidArgument
	}
	for _, field := range fields {
		if field != "title" && field != "content" && field != "completed" {
			return ErrTodoInvalidArgument
		}
	}
	request := idem.ResolveRequest(ctx, opts...)
	if uc.tx == nil {
		return ErrTodoStorageFailure
	}
	var before *Todo
	var updated Todo
	replay := false
	err = uc.tx.ExecTx(ctx, func(ctx context.Context) error {
		var err error
		before, err = uc.GetTodo(ctx, name)
		if err != nil {
			return err
		}
		updated = *before
		for _, field := range fields {
			switch field {
			case "title":
				updated.Title = todo.Title
			case "content":
				updated.Content = todo.Content
			case "completed":
				updated.Completed = todo.Completed
			}
		}
		if len(fields) > 0 {
			if err := uc.repo.UpdateTodo(ctx, &updated, fields); err != nil {
				return err
			}
		}
		return nil
	}, idem.WithIdempotency(request, &updated))
	replay = stderrors.Is(err, idem.ErrIdempotencyReplayed)
	if replay {
		if updated.Project != todo.Project || updated.ID != todo.ID {
			return idem.ErrConflict
		}
		err = nil
	}
	if err != nil {
		return err
	}
	*todo = updated
	if !replay && len(fields) > 0 {
		uc.publish(ctx, "updated", name, func(ctx context.Context) error {
			return uc.pub.TodoUpdated(ctx, &TodoChange{Before: before, After: &updated})
		})
	}
	return nil
}

func (uc *Usecase) DeleteTodo(ctx context.Context, name *v1.TodoName, opts ...idem.WriteOption) (err error) {
	if name == nil || name.Validate() != nil || name.Project == "-" {
		return ErrTodoInvalidArgument
	}
	request := idem.ResolveRequest(ctx, opts...)
	if uc.tx == nil {
		return ErrTodoStorageFailure
	}
	var before *Todo
	replay := false
	err = uc.tx.ExecTx(ctx, func(ctx context.Context) error {
		var err error
		before, err = uc.GetTodo(ctx, name)
		if err != nil {
			return err
		}
		deleted := *before
		deleted.Status = TodoStatusDeleted
		if err := uc.repo.UpdateTodo(ctx, &deleted, []string{"status"}); err != nil {
			return err
		}
		return nil
	}, idem.WithIdempotency(request, nil))
	replay = stderrors.Is(err, idem.ErrIdempotencyReplayed)
	if replay {
		err = nil
	}
	if err != nil {
		return err
	}
	if !replay {
		uc.publish(ctx, "deleted", name, func(ctx context.Context) error { return uc.pub.TodoDeleted(ctx, before) })
	}
	return nil
}

func (uc *Usecase) WatchTodos(parent *v1.ProjectName, filter filtering.Filter) (TodoSubscription, error) {
	if parent == nil || parent.Validate() != nil || parent.Project == "-" {
		return nil, ErrTodoInvalidArgument
	}
	return uc.events.Subscribe(parent, filter)
}

func (uc *Usecase) publish(ctx context.Context, action string, name *v1.TodoName, publish func(context.Context) error) {
	// A disconnected caller must not cancel notification of an already committed write.
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := publish(publishCtx); err != nil {
		uc.logger.ErrorContext(publishCtx, "todo committed but event publication failed", "action", action, "todo", name.String(), "err", err)
	}
}
