package data

import (
	"context"
	"errors"
	"log/slog"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"

	"github.com/go-kratos/kratos-layout/internal/biz"
	pagegorm "github.com/go-kratos/kratos-layout/pkg/gormquery"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// todoRecord is the storage shape. Lifecycle deletion uses status, not DeletedAt.
type todoRecord struct {
	Project   string         `gorm:"type:varchar(255);not null;index:todo_cross_project_id,priority:2;index:todo_project_id,priority:1;index:todo_project_title,priority:1;index:todo_project_created,priority:1;index:todo_project_updated,priority:1"`
	ID        uuid.UUID      `gorm:"type:char(36);primaryKey;index:todo_cross_project_id,priority:3;index:todo_project_id,priority:3;index:todo_project_title,priority:4;index:todo_project_created,priority:4;index:todo_project_updated,priority:4"`
	Title     string         `gorm:"type:varchar(255);not null;index:todo_project_title,priority:3"`
	Content   string         `gorm:"type:text;not null"`
	Completed bool           `gorm:"not null"`
	Status    biz.TodoStatus `gorm:"not null;index:todo_cross_project_id,priority:1;index:todo_status;index:todo_project_id,priority:2;index:todo_project_title,priority:2;index:todo_project_created,priority:2;index:todo_project_updated,priority:2"`
	CreatedAt time.Time      `gorm:"not null;precision:6;index:todo_project_created,priority:3"`
	UpdatedAt time.Time      `gorm:"not null;precision:6;index:todo_updated_at;index:todo_project_updated,priority:3"`
}

func (todoRecord) TableName() string { return "todos" }

func newTodo(t *biz.Todo) *todoRecord {
	return &todoRecord{Project: t.Project, ID: t.ID, Title: t.Title, Content: t.Content, Completed: t.Completed, Status: t.Status, CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt}
}
func toBiz(t *todoRecord) *biz.Todo {
	if t == nil {
		return nil
	}
	return &biz.Todo{Project: t.Project, ID: t.ID, Title: t.Title, Content: t.Content, Completed: t.Completed, Status: t.Status, CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt}
}

func (todoRecord) SortableFields() []string {
	return []string{"project", "title", "created_at", "updated_at"}
}
func (todoRecord) ReadOnlyFields() []string { return []string{"project", "created_at", "updated_at"} }

type todoRepo struct{ data *Data }

func NewTodoRepo(d *Data) (biz.TodoRepo, error) {
	if err := pagegorm.Validate[todoRecord](d.db); err != nil {
		return nil, err
	}
	return &todoRepo{data: d}, nil
}

func storageError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return biz.ErrTodoNotFound
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) || errors.Is(err, gorm.ErrForeignKeyViolated) {
		return biz.ErrTodoInvalidArgument
	}
	// Keep driver errors below the domain boundary; the cause remains in server logs.
	slog.ErrorContext(ctx, "todo storage operation failed", "err", err)
	return biz.ErrTodoStorageFailure
}
func todoIdentity(db *gorm.DB, name *v1.TodoName) *gorm.DB {
	return db.Where("project = ? AND id = ?", name.Project, name.Todo)
}

func (r *todoRepo) GetTodo(ctx context.Context, name *v1.TodoName) (*biz.Todo, error) {
	if name == nil {
		return nil, biz.ErrTodoInvalidArgument
	}
	if err := name.Validate(); err != nil || name.Project == "-" {
		return nil, biz.ErrTodoInvalidArgument
	}
	id, err := uuid.Parse(name.Todo)
	if err != nil || id == uuid.Nil || id.String() != name.Todo {
		return nil, biz.ErrTodoInvalidArgument
	}
	var po todoRecord
	query := todoIdentity(r.data.DB(ctx), name)
	if r.data.transaction(ctx) != nil {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	if err := query.Take(&po).Error; err != nil {
		return nil, storageError(ctx, err)
	}
	return toBiz(&po), nil
}

func (r *todoRepo) ListTodos(ctx context.Context, opts ...biz.ListOption) ([]*biz.Todo, *pagination.Cursor, error) {
	o := biz.ResolveListOptions(opts...)
	predicate, err := pagegorm.Filter[todoRecord](r.data.DB(ctx), o.Filter)
	if err != nil {
		return nil, nil, kerrors.BadRequest("INVALID_LIST_ARGUMENT", "filter: "+err.Error())
	}
	q := r.data.DB(ctx).Where(predicate)
	rows, cursor, err := pagegorm.Find[todoRecord](q, o.OrderBy, o.Page)
	if err != nil {
		if kerrors.IsBadRequest(err) {
			return nil, nil, err
		}
		return nil, nil, storageError(ctx, err)
	}
	result := make([]*biz.Todo, 0, len(rows))
	for i := range rows {
		result = append(result, toBiz(&rows[i]))
	}
	return result, cursor, nil
}

func (r *todoRepo) CreateTodo(ctx context.Context, t *biz.Todo) error {
	if t == nil {
		return biz.ErrTodoInvalidArgument
	}
	parent := &v1.ProjectName{Project: t.Project}
	err := parent.Validate()
	if err != nil || parent.Project == "-" {
		return biz.ErrTodoInvalidArgument
	}
	po := newTodo(t)
	id, err := uuid.NewV7()
	if err != nil {
		return storageError(ctx, err)
	}
	po.Project, po.ID = parent.Project, id
	po.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	po.UpdatedAt = po.CreatedAt
	if err := r.data.DB(ctx).Create(po).Error; err != nil {
		return storageError(ctx, err)
	}
	*t = *toBiz(po)
	return nil
}

func (r *todoRepo) UpdateTodo(ctx context.Context, t *biz.Todo, fields []string) error {
	if t == nil || t.Project == "" || t.ID == uuid.Nil {
		return biz.ErrTodoInvalidArgument
	}
	parent := &v1.ProjectName{Project: t.Project}
	err := parent.Validate()
	if err != nil || parent.Project == "-" {
		return biz.ErrTodoInvalidArgument
	}
	if len(fields) == 0 {
		return nil
	}
	values, err := pagegorm.Updates(r.data.DB(ctx), newTodo(t), fields)
	if err != nil {
		return err
	}
	stamp := time.Now().UTC().Truncate(time.Microsecond)
	values["updated_at"] = stamp
	result := r.data.DB(ctx).Model(&todoRecord{}).Where("project = ? AND id = ?", parent.Project, t.ID).Updates(values)
	if result.Error != nil {
		return storageError(ctx, result.Error)
	}
	if result.RowsAffected == 0 {
		return biz.ErrTodoNotFound
	}
	t.UpdatedAt = stamp
	return nil
}

func (r *todoRepo) DeleteTodo(ctx context.Context, name *v1.TodoName) error {
	if name == nil || name.Validate() != nil || name.Project == "-" {
		return biz.ErrTodoInvalidArgument
	}
	id, err := uuid.Parse(name.Todo)
	if err != nil || id == uuid.Nil || id.String() != name.Todo {
		return biz.ErrTodoInvalidArgument
	}
	result := r.data.DB(ctx).Where("project = ? AND id = ?", name.Project, id).Delete(&todoRecord{})
	if result.Error != nil {
		return storageError(ctx, result.Error)
	}
	if result.RowsAffected == 0 {
		return biz.ErrTodoNotFound
	}
	return nil
}
