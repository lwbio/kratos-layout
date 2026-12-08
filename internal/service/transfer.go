package service

import (
	"regexp"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/pkg/validate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// convertTodo parses an incoming proto into a DO. Timestamps are omitted: they
// are server-assigned and read-only, so only the mutable fields cross over.
//
// The id is left at uuid.Nil when absent or unparseable. Callers that require a
// real id apply validTodoName after parsing; on the create path no id is
// supplied and the storage layer assigns one.
func convertTodo(in *v1.Todo) *biz.Todo {
	if in == nil {
		return nil
	}
	todo := &biz.Todo{
		Title:     in.GetTitle(),
		Content:   in.GetContent(),
		Completed: in.GetCompleted(),
	}
	if name, err := v1.ParseTodoName(in.GetName()); err == nil {
		todo.Project = name.Project
		todo.ID, _ = uuid.Parse(name.Todo)
	}
	return todo
}

// convertTodoUpdate resolves the effective fields and copies only their values.
// An empty field list preserves identity but carries no mutable update values.
func convertTodoUpdate(req *v1.UpdateTodoRequest) (*biz.Todo, []string, error) {
	in := req.GetTodo()
	name, err := v1.ParseTodoName(in.GetName())
	if err != nil || !validTodoName(name) {
		return nil, nil, biz.ErrTodoInvalidArgument
	}
	fields, err := validate.UpdatePaths(req)
	if err != nil {
		return nil, nil, biz.ErrTodoInvalidArgument
	}
	id, err := uuid.Parse(name.Todo)
	if err != nil {
		return nil, nil, biz.ErrTodoInvalidArgument
	}
	todo := &biz.Todo{Project: name.Project, ID: id}
	for _, field := range fields {
		switch field {
		case "title":
			todo.Title = in.GetTitle()
		case "content":
			todo.Content = in.GetContent()
		case "completed":
			todo.Completed = in.GetCompleted()
		default:
			return nil, nil, biz.ErrTodoInvalidArgument
		}
	}
	return todo, fields, nil
}

// newTodoEvent wraps an outgoing todo in a stream event. It takes the reply
// shape directly so handlers that already hold one do not round-trip it back
// through a DO, which would drop the server-assigned timestamps.
func newTodoEvent(action string, todo *v1.Todo) *v1.TodoEvent {
	return &v1.TodoEvent{
		Action:    action,
		Todo:      todo,
		EventTime: timestamppb.Now(),
	}
}

func convertTodoReply(in *biz.Todo) *v1.Todo {
	if in == nil {
		return nil
	}
	return &v1.Todo{
		Name:       (&v1.TodoName{Project: in.Project, Todo: in.ID.String()}).String(),
		Title:      in.Title,
		Content:    in.Content,
		Completed:  in.Completed,
		State:      convertTodoStatus(in.Status),
		CreateTime: timestamppb.New(in.CreatedAt),
		UpdateTime: timestamppb.New(in.UpdatedAt),
	}
}

// convertTodoStatus maps a domain status onto the api enum. The two share their
// numeric values, but the mapping is written out so neither side can drift into
// the other silently.
func convertTodoStatus(in biz.TodoStatus) v1.Todo_State {
	switch in {
	case biz.TodoStatusActive:
		return v1.Todo_ACTIVE
	case biz.TodoStatusDeleted:
		return v1.Todo_DELETED
	default:
		return v1.Todo_STATE_UNSPECIFIED
	}
}

// Project and UUID policies are API-specific; generated helpers only validate structure.
var projectIDPattern = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)

func validProjectName(name *v1.ProjectName, crossProject bool) bool {
	return name != nil && name.Validate() == nil &&
		((crossProject && name.Project == "-") || projectIDPattern.MatchString(name.Project))
}

func validTodoName(name *v1.TodoName) bool {
	if name == nil || name.Validate() != nil || !validProjectName(&v1.ProjectName{Project: name.Project}, false) {
		return false
	}
	id, err := uuid.Parse(name.Todo)
	return err == nil && id != uuid.Nil && id.String() == name.Todo
}
