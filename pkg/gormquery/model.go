package gormquery

import (
	"context"
	"fmt"
	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"reflect"
	"strconv"
	"sync"
	"time"

	filtergorm "github.com/go-kratos/kratos-layout/pkg/aip/filtering/gorm"
	"github.com/google/uuid"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// Policy declares extra sortable columns and columns excluded from explicit updates.
// Primary keys are always sortable and never writable. Methods must be deterministic
// and safe to call on a zero value.
type Policy interface {
	SortableFields() []string
	ReadOnlyFields() []string
}

var models sync.Map

// model derives storage fields from GORM metadata. API aliases belong upstream.
type model[T any] struct {
	pager[T]
	Types    map[string]string
	columns  map[string]any
	writable map[string]*schema.Field
}

func modelFor[T Policy](db *gorm.DB) (*model[T], error) {
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		return nil, fmt.Errorf("query policy must use a struct value receiver")
	}
	var row T
	statement := &gorm.Statement{DB: db}
	if err := statement.Parse(&row); err != nil {
		return nil, err
	}
	s := statement.Schema
	if cached, ok := models.Load(s); ok {
		return cached.(*model[T]), nil
	}
	sortable := row.SortableFields()
	readonly := map[string]bool{}
	for _, name := range row.ReadOnlyFields() {
		if s.FieldsByDBName[name] == nil {
			return nil, fmt.Errorf("unknown read-only field %q", name)
		}
		readonly[name] = true
	}
	var writable []string
	for name, field := range s.FieldsByDBName {
		if !field.PrimaryKey && field.Updatable && !readonly[name] {
			writable = append(writable, name)
		}
	}
	m := &model[T]{pager: pager[T]{Fields: map[string]field[T]{}}, Types: map[string]string{}, columns: map[string]any{}, writable: map[string]*schema.Field{}}
	for _, f := range s.Fields {
		if f.DBName == "" {
			continue
		}
		field, err := modelField[T](f)
		if err != nil {
			continue
		}
		m.Fields[f.DBName] = field
		m.Types[f.DBName] = field.Type
		m.columns[f.DBName] = clause.Column{Name: f.DBName}
	}
	for _, key := range s.PrimaryFields {
		m.Unique = append(m.Unique, key.DBName)
	}
	allowed := map[string]bool{}
	for _, name := range append(append([]string{}, sortable...), m.Unique...) {
		field, ok := m.Fields[name]
		if !ok || field.Encode == nil {
			return nil, fmt.Errorf("unsupported sort field %q", name)
		}
		allowed[name] = true
	}
	for name, field := range m.Fields {
		if !allowed[name] {
			field.Encode = nil
			field.Decode = nil
			m.Fields[name] = field
		}
	}
	for _, name := range writable {
		f := s.FieldsByDBName[name]
		if f == nil || f.PrimaryKey || !f.Updatable {
			return nil, fmt.Errorf("unsupported update field %q", name)
		}
		m.writable[name] = f
	}
	if _, err := m.order(ordering.OrderBy{}); err != nil {
		return nil, err
	}
	actual, _ := models.LoadOrStore(s, m)
	return actual.(*model[T]), nil
}

func modelField[T any](f *schema.Field) (field[T], error) {
	get := func(row T) any { value, _ := f.ValueOf(context.Background(), reflect.ValueOf(row)); return value }
	typ := f.FieldType
	if typ.Kind() == reflect.Pointer {
		return field[T]{}, fmt.Errorf("nullable field")
	}
	if typ == reflect.TypeFor[time.Time]() {
		return timeField(f.DBName, func(row T) time.Time { return get(row).(time.Time) }), nil
	}
	if typ == reflect.TypeFor[uuid.UUID]() {
		return uuidField(f.DBName, func(row T) uuid.UUID { return get(row).(uuid.UUID) }), nil
	}
	switch typ.Kind() {
	case reflect.String:
		return stringField(f.DBName, func(row T) string { return reflect.ValueOf(get(row)).String() }), nil
	case reflect.Bool:
		return field[T]{Field: filtergorm.Field{Column: f.DBName, Type: "bool"}, Encode: func(row T) string { return strconv.FormatBool(reflect.ValueOf(get(row)).Bool()) }, Decode: func(s string) (any, error) { return strconv.ParseBool(s) }}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return field[T]{Field: filtergorm.Field{Column: f.DBName, Type: "int"}, Encode: func(row T) string { return strconv.FormatInt(reflect.ValueOf(get(row)).Int(), 10) }, Decode: func(s string) (any, error) { return strconv.ParseInt(s, 10, typ.Bits()) }}, nil
	}
	return field[T]{}, fmt.Errorf("unsupported field %s", f.Name)
}

func (m *model[T]) Filter(f filtering.Filter) (clause.Expression, error) {
	return filtergorm.Parse(f, m.Types, m.columns)
}

// Updates returns only explicitly allowed columns, retaining zero values.
func (m *model[T]) Updates(ctx context.Context, row *T, fields []string) (map[string]any, error) {
	values := make(map[string]any, len(fields))
	for _, name := range fields {
		field := m.writable[name]
		if field == nil {
			return nil, invalid("unsupported update field " + name)
		}
		value, _ := field.ValueOf(ctx, reflect.ValueOf(row))
		values[name] = value
	}
	return values, nil
}

// Validate checks policy and warms the model cache using this DB's schema.
func Validate[T Policy](db *gorm.DB) error { _, err := modelFor[T](db); return err }
func Filter[T Policy](db *gorm.DB, f filtering.Filter) (clause.Expression, error) {
	m, err := modelFor[T](db)
	if err != nil {
		return nil, err
	}
	return m.Filter(f)
}
func Find[T Policy](db *gorm.DB, order ordering.OrderBy, page pagination.Page) ([]T, *pagination.Cursor, error) {
	m, err := modelFor[T](db)
	if err != nil {
		return nil, nil, err
	}
	return m.Find(db, order, page)
}
func Updates[T Policy](db *gorm.DB, row *T, fields []string) (map[string]any, error) {
	m, err := modelFor[T](db)
	if err != nil {
		return nil, err
	}
	return m.Updates(db.Statement.Context, row, fields)
}
