package biz

import (
	"context"
	"io"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
)

// ListOption configures todo list queries.
type ListOption func(*ListOptions)
type ListOptions struct {
	Filter  filtering.Filter
	OrderBy ordering.OrderBy
	Page    pagination.Page
}

func ListFilter(filter filtering.Filter) ListOption {
	return func(o *ListOptions) { o.Filter = filter }
}
func ListOrderBy(orderBy ordering.OrderBy) ListOption {
	return func(o *ListOptions) { o.OrderBy = orderBy }
}

// ListPage supplies immutable pagination inputs.
func ListPage(page pagination.Page) ListOption {
	return func(o *ListOptions) { o.Page = page }
}

func ResolveListOptions(opts ...ListOption) ListOptions {
	options := ListOptions{Page: pagination.Page{Size: pagination.DefaultPageSize}}
	for _, opt := range opts {
		opt(&options)
	}
	return options
}

type TodoSubscription interface {
	Recv(context.Context) (*TodoEvent, error)
	Done() <-chan struct{}
	Err() error
	Close()
}

// PubRepo publishes domain changes; broker messages stay in the data implementation.
type PubRepo interface {
	TodoCreated(context.Context, *Todo) error
	TodoUpdated(context.Context, *TodoChange) error
	// TodoDeleted publishes the last active snapshot of the deleted resource.
	TodoDeleted(context.Context, *Todo) error
}

type TodoEvents interface {
	Deliver(context.Context, *TodoEvent) error
	Subscribe(*v1.ProjectName, filtering.Filter) (TodoSubscription, error)
}

// TodoRepo is a todo repo.
type TodoRepo interface {
	GetTodo(context.Context, *v1.TodoName) (*Todo, error)
	ListTodos(context.Context, ...ListOption) ([]*Todo, *pagination.Cursor, error)
	CreateTodo(context.Context, *Todo) error
	// UpdateTodo accepts internal status transitions from Active to Deleted.
	UpdateTodo(context.Context, *Todo, []string) error
	// DeleteTodo permanently removes a record, including soft-deleted records.
	DeleteTodo(context.Context, *v1.TodoName) error
}

// Transaction commits on success and rolls back on error or panic. Repositories
// must receive the callback context; nested calls are not supported.
// idem.ErrIdempotencyReplayed is returned only after a replay transaction completes.
type Transaction interface {
	ExecTx(context.Context, func(ctx context.Context) error, ...idem.TxOption) error
}

// Storager hides the external Storage protocol from business code.
type Storager interface {
	// Upload reads incrementally; the caller owns src and must make blocking
	// readers respect cancellation. Failed uploads are not automatically retried.
	Upload(ctx context.Context, filename string, src io.Reader) (string, error)
	// Download returns a streaming reader. Always close it, even on early exit.
	Download(ctx context.Context, name string) (io.ReadCloser, error)
	GenLink(ctx context.Context, name string) (string, error)
}
