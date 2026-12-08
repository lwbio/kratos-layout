// Package gormquery provides model-policy filtering, keyset pagination and updates.
package gormquery

import (
	"fmt"
	"reflect"
	"time"

	filtergorm "github.com/go-kratos/kratos-layout/pkg/aip/filtering/gorm"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	"go.einride.tech/aip/ordering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Field shares filter metadata; only sortable fields need a value codec.
// Values must be non-null. Column names and codecs are trusted application code.
type field[T any] struct {
	filtergorm.Field
	Encode func(T) string
	Decode func(string) (any, error)
}

func stringField[T any](column string, get func(T) string) field[T] {
	return field[T]{Field: filtergorm.Field{Column: column, Type: "string"}, Encode: get,
		Decode: func(value string) (any, error) { return value, nil }}
}

func uuidField[T any](column string, get func(T) uuid.UUID) field[T] {
	return field[T]{Field: filtergorm.Field{Column: column, Type: "string"},
		Encode: func(row T) string { return get(row).String() },
		Decode: func(value string) (any, error) {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil || id.String() != value {
				return nil, fmt.Errorf("invalid UUID")
			}
			return id.String(), nil
		}}
}

func timeField[T any](column string, get func(T) time.Time) field[T] {
	return field[T]{Field: filtergorm.Field{Column: column, Type: "time"},
		Encode: func(row T) string { return get(row).UTC().Format(time.RFC3339Nano) },
		Decode: func(value string) (any, error) {
			stamp, err := time.Parse(time.RFC3339Nano, value)
			return stamp.UTC(), err
		}}
}

// Pager holds immutable resource metadata. Unique lists the fields which together
// identify a row; they are appended to user ordering when absent.
type pager[T any] struct {
	Fields map[string]field[T]
	Unique []string
}

func invalid(message string) error { return errors.BadRequest("INVALID_LIST_ARGUMENT", message) }

func (p pager[T]) order(input ordering.OrderBy) ([]ordering.Field, error) {
	if len(p.Unique) == 0 {
		return nil, invalid("pagination requires a unique key")
	}
	fields := append([]ordering.Field(nil), input.Fields...)
	seen := make(map[string]bool)
	for _, field := range fields {
		if seen[field.Path] {
			return nil, invalid("order_by: duplicate field")
		}
		seen[field.Path] = true
	}
	desc := false
	if len(fields) > 0 {
		desc = fields[len(fields)-1].Desc
	}
	for _, name := range p.Unique {
		if !seen[name] {
			fields = append(fields, ordering.Field{Path: name, Desc: desc})
			seen[name] = true
		}
	}
	for _, field := range fields {
		metadata, ok := p.Fields[field.Path]
		if !ok || metadata.Column == "" || metadata.Encode == nil || metadata.Decode == nil {
			return nil, invalid("order_by: unsupported field " + field.Path)
		}
	}
	return fields, nil
}

func (p pager[T]) seek(fields []ordering.Field, cursor *pagination.Cursor) (clause.Expression, error) {
	values := cursor.Values()
	if len(values) != len(fields) {
		return nil, invalid("page_token: invalid sort values")
	}
	var alternatives, prefix []clause.Expression
	for i, field := range fields {
		metadata := p.Fields[field.Path]
		value, err := metadata.Decode(values[i])
		if err != nil {
			return nil, invalid("page_token: invalid sort value for " + field.Path)
		}
		column := clause.Column{Name: metadata.Column}
		var comparison clause.Expression = clause.Gt{Column: column, Value: value}
		if field.Desc {
			comparison = clause.Lt{Column: column, Value: value}
		}
		conditions := append(append([]clause.Expression(nil), prefix...), comparison)
		alternatives = append(alternatives, clause.And(conditions...))
		prefix = append(prefix, clause.Eq{Column: column, Value: value})
	}
	return clause.Or(alternatives...), nil
}

// Find owns ORDER BY and LIMIT. It rejects competing query clauses, including
// those added by scopes, rather than silently changing their meaning.
func (p pager[T]) Find(db *gorm.DB, order ordering.OrderBy, page pagination.Page) ([]T, *pagination.Cursor, error) {
	if page.Size <= 0 || page.Size > pagination.MaxPageSize {
		return nil, nil, invalid("page_size: out of range")
	}
	fields, err := p.order(order)
	if err != nil {
		return nil, nil, err
	}
	var after clause.Expression
	if !page.Cursor.IsZero() {
		after, err = p.seek(fields, page.Cursor)
		if err != nil {
			return nil, nil, err
		}
	}
	query := db.Session(&gorm.Session{}).Scopes(p.scope(fields, after, page.Size+1))
	var rows []T
	result := query.Find(&rows)
	if result.Error != nil {
		return nil, nil, result.Error
	}
	// Nested scopes and model callbacks run after ordinary scopes. Verify that
	// they did not replace the ordering or limit before exposing any results.
	if err := p.verify(result, fields, page.Size+1); err != nil {
		return nil, nil, err
	}
	if len(rows) <= page.Size {
		return rows, nil, nil
	}
	rows = rows[:page.Size]
	values := make([]string, len(fields))
	for i, field := range fields {
		values[i] = p.Fields[field.Path].Encode(rows[len(rows)-1])
	}
	return rows, pagination.NewCursor(values...), nil
}

func (p pager[T]) columns(fields []ordering.Field) []clause.OrderByColumn {
	columns := make([]clause.OrderByColumn, len(fields))
	for i, field := range fields {
		columns[i] = clause.OrderByColumn{Column: clause.Column{Name: p.Fields[field.Path].Column}, Desc: field.Desc}
	}
	return columns
}

func (p pager[T]) scope(fields []ordering.Field, after clause.Expression, limit int) func(*gorm.DB) *gorm.DB {
	return func(tx *gorm.DB) *gorm.DB {
		for _, name := range []string{"ORDER BY", "LIMIT"} {
			if _, exists := tx.Statement.Clauses[name]; exists {
				tx.AddError(invalid("pagination query already contains " + name))
				return tx
			}
		}
		tx = tx.Clauses(clause.OrderBy{Columns: p.columns(fields)})
		if after != nil {
			tx = tx.Where(after)
		}
		return tx.Limit(limit)
	}
}

func (p pager[T]) verify(db *gorm.DB, fields []ordering.Field, size int) error {
	order, ok := db.Statement.Clauses["ORDER BY"].Expression.(clause.OrderBy)
	if !ok || order.Expression != nil || !reflect.DeepEqual(order.Columns, p.columns(fields)) {
		return invalid("pagination ordering was changed by a scope or callback")
	}
	limit, ok := db.Statement.Clauses["LIMIT"].Expression.(clause.Limit)
	if !ok || limit.Limit == nil || *limit.Limit != size || limit.Offset != 0 {
		return invalid("pagination limit was changed by a scope or callback")
	}
	return nil
}
