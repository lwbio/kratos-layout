// Package aip parses protobuf-declared list policies independently of transport.
package aip

import (
	"context"

	"github.com/go-kratos/kratos-layout/pkg/aip/pagination"
	"github.com/go-kratos/kratos/v3/errors"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
)

// Request is the standard protobuf list request shape.
type Request interface {
	pagination.Request
	filtering.Request
	ordering.Request
}

// List contains parsed public API parameters. Treat it and its nested values as
// read-only, especially when sharing it through a context.
type List struct {
	Filter  filtering.Filter
	OrderBy ordering.OrderBy
	Page    pagination.Page
	tokens  pagination.Parsed
}

type contextKey struct{}

// NewContext attaches a complete, read-only parsing result.
func NewContext(ctx context.Context, list *List) context.Context {
	return context.WithValue(ctx, contextKey{}, list)
}

// FromContext never parses implicitly. A missing or nil result returns false.
func FromContext(ctx context.Context) (*List, bool) {
	list, ok := ctx.Value(contextKey{}).(*List)
	return list, ok && list != nil
}

// Parse validates annotations and parses a request without mutating it.
// Resource-specific execution constraints remain the responsibility of the
// data filter adapter; parsing does not imply every backend supports an AST.
func Parse(req Request) (*List, error) {
	if req == nil || !req.ProtoReflect().IsValid() {
		return nil, invalid("request", "must be a non-nil protobuf message")
	}
	rules, err := rulesFor(req.ProtoReflect().Descriptor())
	if err != nil {
		return nil, errors.InternalServer("INVALID_LIST_RULES", err.Error())
	}
	page, err := pagination.Parse(req)
	if err != nil {
		return nil, err
	}
	filter, err := filtering.ParseFilter(req, rules.filter)
	if err != nil {
		return nil, invalid("filter", err.Error())
	}
	order, err := ordering.ParseOrderBy(req)
	if err != nil {
		return nil, invalid("order_by", err.Error())
	}
	if err := order.ValidateForPaths(rules.order...); err != nil {
		return nil, invalid("order_by", err.Error())
	}
	return &List{Filter: filter, OrderBy: order, Page: page.Page, tokens: page}, nil
}

func invalid(field, message string) error {
	return errors.BadRequest("INVALID_LIST_ARGUMENT", field+": "+message)
}

// NextPageToken encodes a storage boundary using the original request binding.
func (l *List) NextPageToken(cursor *pagination.Cursor) string {
	return l.tokens.NextPageToken(cursor)
}
