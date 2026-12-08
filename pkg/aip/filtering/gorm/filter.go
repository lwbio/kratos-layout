// Package gorm translates checked AIP filters into bound GORM expressions.
package gorm

import (
	"fmt"

	"github.com/go-kratos/kratos-layout/pkg/aip/filtering"
	aip "go.einride.tech/aip/filtering"
	"gorm.io/gorm/clause"
)

// Field is shared storage metadata for filtering, ordering and pagination.
// A resource may override its filter expression (e.g. a full resource name)
// without changing the physical column used for ordering.
type Field struct {
	Column string
	Type   string
}

// Parse builds a WHERE expression. Fields and columns are trusted application
// configuration; filter literals are always bound parameters.
func Parse(f aip.Filter, fields map[string]string, columns map[string]any) (clause.Expression, error) {
	for name := range fields {
		if columns[name] == nil {
			return nil, fmt.Errorf("missing filter column %q", name)
		}
	}
	predicate, err := filtering.Compile(f, fields)
	if err != nil {
		return nil, err
	}
	return expression(predicate, columns), nil
}

// GORM quotes field references and binds literal values. No user SQL is interpolated.
func expression(p *filtering.Predicate, columns map[string]any) clause.Expression {
	switch p.Op {
	case "true":
		return clause.Expr{SQL: "TRUE"}
	case "and", "or", "not":
		children := make([]clause.Expression, 0, len(p.Children))
		for _, c := range p.Children {
			children = append(children, expression(c, columns))
		}
		switch p.Op {
		case "and":
			return clause.And(children...)
		case "or":
			return clause.Or(children...)
		default:
			return clause.Not(children...)
		}
	}
	operand := func(o filtering.Operand) any {
		if o.Field != "" {
			return columns[o.Field]
		}
		return o.Value
	}
	if p.Op == "contains" {
		return clause.Expr{SQL: "INSTR(?, ?) > 0", Vars: []any{operand(p.Left), p.Right.Value}}
	}
	return clause.Expr{SQL: "? " + p.Op + " ?", Vars: []any{operand(p.Left), operand(p.Right)}}
}
