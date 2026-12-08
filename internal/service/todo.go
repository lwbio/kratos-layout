package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	streamio "github.com/go-kratos/kratos-layout/pkg/stream"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/pkg/aip"
	filterexpr "github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TodoService is a todo service.
type TodoService struct {
	v1.UnimplementedTodoServiceServer

	uc     *biz.Usecase
	logger *slog.Logger
}

// NewTodoService new a todo service.
func NewTodoService(uc *biz.Usecase, loggers ...*slog.Logger) *TodoService {
	s := &TodoService{uc: uc, logger: slog.Default()}
	if len(loggers) > 0 && loggers[0] != nil {
		s.logger = loggers[0]
	}
	return s
}

// CreateTodo creates a todo item.
func (s *TodoService) CreateTodo(ctx context.Context, req *v1.CreateTodoRequest) (*v1.Todo, error) {
	parent, err := req.ParseParentResource()
	if err != nil || !validProjectName(parent, false) {
		return nil, biz.ErrTodoInvalidArgument
	}
	todo := convertTodo(req.GetTodo())
	err = s.uc.CreateTodo(ctx, parent, todo)
	if err != nil {
		return nil, err
	}
	return convertTodoReply(todo), nil
}

// GetTodo returns a todo item by ID.
func (s *TodoService) GetTodo(ctx context.Context, req *v1.GetTodoRequest) (*v1.Todo, error) {
	name, err := req.ParseNameResource()
	if err != nil || !validTodoName(name) {
		return nil, biz.ErrTodoInvalidArgument
	}
	todo, err := s.uc.GetTodo(ctx, name)
	if err != nil {
		return nil, err
	}
	return convertTodoReply(todo), nil
}

// ListTodos lists todo items.
func (s *TodoService) ListTodos(ctx context.Context, req *v1.ListTodosRequest) (*v1.ListTodosResponse, error) {
	parent, err := req.ParseParentResource()
	if err != nil || !validProjectName(parent, true) {
		return nil, biz.ErrTodoInvalidArgument
	}
	if parent.Project == "-" && req.GetOrderBy() != "" {
		return nil, kerrors.BadRequest("INVALID_LIST_ARGUMENT", "order_by is not supported across projects")
	}
	list, err := parseTodoList(req)
	if err != nil {
		return nil, err
	}
	todos, cursor, err := s.uc.ListTodos(
		ctx,
		parent,
		biz.ListFilter(list.Filter),
		biz.ListOrderBy(list.OrderBy),
		biz.ListPage(list.Page),
	)
	if err != nil {
		return nil, err
	}
	set := &v1.ListTodosResponse{
		NextPageToken: list.NextPageToken(cursor),
		Todos:         make([]*v1.Todo, 0, len(todos)),
	}
	for _, todo := range todos {
		set.Todos = append(set.Todos, convertTodoReply(todo))
	}
	return set, nil
}

// UpdateTodo updates a todo item.
func (s *TodoService) UpdateTodo(ctx context.Context, req *v1.UpdateTodoRequest) (*v1.Todo, error) {
	todo, fields, err := convertTodoUpdate(req)
	if err != nil {
		return nil, err
	}

	err = s.uc.UpdateTodo(ctx, todo, fields)
	if err != nil {
		return nil, err
	}
	return convertTodoReply(todo), nil
}

// DeleteTodo soft-deletes a todo item.
func (s *TodoService) DeleteTodo(ctx context.Context, req *v1.DeleteTodoRequest) (*emptypb.Empty, error) {
	name, err := req.ParseNameResource()
	if err != nil || !validTodoName(name) {
		return nil, biz.ErrTodoInvalidArgument
	}

	if err := s.uc.DeleteTodo(ctx, name); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// WatchTodos sends an initial snapshot followed by best-effort live changes.
func (s *TodoService) WatchTodos(req *v1.WatchTodosRequest, stream v1.TodoService_WatchTodosServer) error {
	sender := streamio.New(stream, 10*time.Second)
	ctx := sender.Context()
	parent, err := req.ParseParentResource()
	if err != nil || !validProjectName(parent, false) {
		return biz.ErrTodoInvalidArgument
	}
	list, err := parseTodoList(req)
	if err != nil {
		return err
	}
	subscription, err := s.uc.WatchTodos(parent, list.Filter)
	if err != nil {
		return err
	}
	defer subscription.Close()
	todos, _, err := s.uc.ListTodos(ctx, parent,
		biz.ListFilter(list.Filter),
		biz.ListOrderBy(list.OrderBy),
		biz.ListPage(list.Page),
	)
	if err != nil {
		return err
	}
	if err := sender.Open(); err != nil {
		return err
	}
	for _, todo := range todos {
		if err := sender.Send(subscription, newTodoEvent("snapshot", convertTodoReply(todo))); err != nil {
			return err
		}
	}
	for {
		event, err := subscription.Recv(ctx)
		if err != nil {
			return err
		}
		reply := &v1.TodoEvent{EventId: event.ID, Action: event.Action, Todo: convertTodoReply(event.After), EventTime: timestamppb.New(event.Time)}
		if err := sender.Send(subscription, reply); err != nil {
			return err
		}
	}
}

// SyncTodos exchanges todo changes in both directions.
func (s *TodoService) SyncTodos(stream v1.TodoService_SyncTodosServer) error {
	ctx := streamio.Context(stream.Context())
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		var event *v1.TodoEvent
		switch strings.ToLower(req.GetAction()) {
		case "create":
			todo, err := s.CreateTodo(ctx, &v1.CreateTodoRequest{Parent: req.GetParent(), Todo: req.GetTodo(), RequestId: req.GetRequestId()})
			if err != nil {
				return err
			}
			event = newTodoEvent("created", todo)
		case "update":
			todo, err := s.UpdateTodo(ctx, &v1.UpdateTodoRequest{
				Todo:       req.GetTodo(),
				UpdateMask: req.GetUpdateMask(),
				RequestId:  req.GetRequestId(),
			})
			if err != nil {
				return err
			}
			event = newTodoEvent("updated", todo)
		case "delete":
			id := req.GetName()
			if id == "" {
				id = req.GetTodo().GetName()
			}
			if _, err := s.DeleteTodo(ctx, &v1.DeleteTodoRequest{Name: id, RequestId: req.GetRequestId()}); err != nil {
				return err
			}
			// The record is hidden from reads now, so only the id and the
			// resulting status are meaningful.
			event = newTodoEvent("deleted", &v1.Todo{
				Name:  id,
				State: v1.Todo_DELETED,
			})
		default:
			return biz.ErrTodoInvalidArgument
		}
		if err := stream.Send(event); err != nil {
			return err
		}
	}
}

// DoSomethingOnTodoCreated records the consumed event.
func (s *TodoService) DoSomethingOnTodoCreated(ctx context.Context, e *v1.TodoCreatedEvent) error {
	s.logger.InfoContext(ctx, "handle todo event", "event_id", e.GetId(), "action", "created", "name", e.GetTodo().GetName())
	return nil
}

// DoSomethingOnTodoUpdated records the consumed event.
func (s *TodoService) DoSomethingOnTodoUpdated(ctx context.Context, e *v1.TodoUpdatedEvent) error {
	s.logger.InfoContext(ctx, "handle todo event", "event_id", e.GetId(), "action", "updated", "name", e.GetAfter().GetName())
	return nil
}

// DoSomethingOnTodoDeleted records the consumed event.
func (s *TodoService) DoSomethingOnTodoDeleted(ctx context.Context, e *v1.TodoDeletedEvent) error {
	s.logger.InfoContext(ctx, "handle todo event", "event_id", e.GetId(), "action", "deleted", "name", e.GetBefore().GetName())
	return nil
}

// Translate public API fields before passing queries into the domain.
func parseTodoList(req aip.Request) (*aip.List, error) {
	list, err := aip.Parse(req)
	if err != nil {
		return nil, err
	}
	aliases := map[string]string{"create_time": "created_at", "update_time": "updated_at"}
	list.Filter, err = filterexpr.RenameFields(list.Filter, aliases)
	if err != nil {
		return nil, err
	}
	for i, field := range list.OrderBy.Fields {
		if name, ok := aliases[field.Path]; ok {
			list.OrderBy.Fields[i].Path = name
		}
	}
	return list, nil
}
