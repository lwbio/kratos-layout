package biz

import (
	"log/slog"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(NewUsecase)

// Usecase owns Todo writes and their post-commit notifications.
type Usecase struct {
	storager Storager
	tx       Transaction
	pub      PubRepo
	repo     TodoRepo
	events   TodoEvents
	logger   *slog.Logger
}

// NewUsecase new a Todo usecase.
func NewUsecase(repo TodoRepo, events TodoEvents, pub PubRepo, tx Transaction, storager Storager, logger *slog.Logger) *Usecase {
	return &Usecase{repo: repo, events: events, pub: pub, tx: tx, storager: storager, logger: logger}
}

var (
	// ErrTodoNotFound is returned when a todo does not exist.
	ErrTodoNotFound = errors.NotFound(v1.ErrorReason_TODO_NOT_FOUND.String(), "todo not found")
	// ErrTodoInvalidArgument is returned when a todo request is invalid.
	ErrTodoInvalidArgument = errors.BadRequest(v1.ErrorReason_TODO_INVALID_ARGUMENT.String(), "invalid todo argument")
	ErrTodoStorageFailure  = errors.InternalServer(v1.ErrorReason_TODO_STORAGE_FAILURE.String(), "todo storage operation failed")
	ErrTodoWatchOverflow   = errors.New(429, v1.ErrorReason_TODO_WATCH_OVERFLOW.String(), "watch buffer full; reconnect for a fresh snapshot")
	ErrTodoWatchClosed     = errors.ServiceUnavailable(v1.ErrorReason_TODO_WATCH_CLOSED.String(), "watch server is stopping")
)

// External storage errors use local reasons and never expose upstream details.
var (
	ErrStorageUnavailable      = errors.ServiceUnavailable("STORAGE_UNAVAILABLE", "storage service unavailable")
	ErrStorageNotFound         = errors.NotFound("STORAGE_NOT_FOUND", "storage object not found")
	ErrStorageInvalidArgument  = errors.BadRequest("STORAGE_INVALID_ARGUMENT", "invalid storage argument")
	ErrStorageUnauthenticated  = errors.Unauthorized("STORAGE_UNAUTHENTICATED", "storage authentication required")
	ErrStoragePermissionDenied = errors.Forbidden("STORAGE_PERMISSION_DENIED", "storage access denied")
	ErrStorageConflict         = errors.Conflict("STORAGE_CONFLICT", "storage object conflict")
	ErrStorageFailure          = errors.InternalServer("STORAGE_FAILURE", "storage operation failed")
)
