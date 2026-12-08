// Package filtering compiles checked AIP filters for SQL and in-memory matching.
package filtering

import (
	"cmp"
	"fmt"
	"google.golang.org/protobuf/proto"
	"strings"
	"time"

	aip "go.einride.tech/aip/filtering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// Operand is a domain field reference or a typed literal.
type Operand struct {
	Field string
	Value any
}

// Predicate is a storage-independent filter shared by queries and event matching.
// Operators are and, or, not, =, !=, <, <=, >, >=, contains, and true.
type Predicate struct {
	Op          string
	Children    []*Predicate
	Left, Right Operand
}

func Compile(f aip.Filter, fields map[string]string) (*Predicate, error) {
	if f.CheckedExpr == nil || f.CheckedExpr.Expr == nil {
		return &Predicate{Op: "true"}, nil
	}
	return compilePredicate(f.CheckedExpr.Expr, fields)
}
func compilePredicate(e *expr.Expr, fields map[string]string) (*Predicate, error) {
	if e == nil {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	if ident := e.GetIdentExpr(); ident != nil {
		if fields[ident.Name] != "bool" {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		return &Predicate{Op: "=", Left: Operand{Field: ident.Name}, Right: Operand{Value: true}}, nil
	}
	if c := e.GetConstExpr(); c != nil {
		if _, ok := c.ConstantKind.(*expr.Constant_BoolValue); !ok {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		return &Predicate{Op: "=", Left: Operand{Value: c.GetBoolValue()}, Right: Operand{Value: true}}, nil
	}
	call := e.GetCallExpr()
	if call == nil {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	ops := map[string]string{
		aip.FunctionAnd: "and", aip.FunctionFuzzyAnd: "and", aip.FunctionOr: "or", aip.FunctionNot: "not",
		aip.FunctionEquals: "=", aip.FunctionNotEquals: "!=", aip.FunctionLessThan: "<", aip.FunctionLessEquals: "<=",
		aip.FunctionGreaterThan: ">", aip.FunctionGreaterEquals: ">=", aip.FunctionHas: "contains",
	}
	op, ok := ops[call.Function]
	if !ok {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	p := &Predicate{Op: op}
	if op == "and" || op == "or" || op == "not" {
		if len(call.Args) == 0 || (op == "not" && len(call.Args) != 1) {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		for _, arg := range call.Args {
			child, err := compilePredicate(arg, fields)
			if err != nil {
				return nil, err
			}
			p.Children = append(p.Children, child)
		}
		return p, nil
	}
	if len(call.Args) != 2 {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	var leftType, rightType string
	var err error
	p.Left, leftType, err = compileOperand(call.Args[0], fields)
	if err != nil {
		return nil, err
	}
	p.Right, rightType, err = compileOperand(call.Args[1], fields)
	if err != nil {
		return nil, err
	}
	// AIP accepts quoted RFC3339 literals against timestamp fields without
	// rewriting the checked expression into a timestamp() call.
	if leftType == "time" && rightType == "string" && p.Right.Field == "" {
		stamp, err := time.Parse(time.RFC3339Nano, p.Right.Value.(string))
		if err != nil {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		p.Right.Value, rightType = stamp, "time"
	}
	if rightType == "time" && leftType == "string" && p.Left.Field == "" {
		stamp, err := time.Parse(time.RFC3339Nano, p.Left.Value.(string))
		if err != nil {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		p.Left.Value, leftType = stamp, "time"
	}
	if leftType != rightType || (op == "contains" && (leftType != "string" || p.Left.Field == "" || p.Right.Field != "")) {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	if leftType == "bool" && op != "=" && op != "!=" {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	return p, nil
}
func compileOperand(e *expr.Expr, fields map[string]string) (Operand, string, error) {
	if ident := e.GetIdentExpr(); ident != nil {
		field := ident.Name
		if typ, ok := fields[field]; ok {
			return Operand{Field: field}, typ, nil
		}
	}
	if c := e.GetConstExpr(); c != nil {
		switch c.ConstantKind.(type) {
		case *expr.Constant_Int64Value:
			return Operand{Value: c.GetInt64Value()}, "int", nil
		case *expr.Constant_StringValue:
			return Operand{Value: c.GetStringValue()}, "string", nil
		case *expr.Constant_BoolValue:
			return Operand{Value: c.GetBoolValue()}, "bool", nil
		case *expr.Constant_TimestampValue:
			return Operand{Value: c.GetTimestampValue().AsTime()}, "time", nil
		}
	}
	if call := e.GetCallExpr(); call != nil && call.Function == aip.FunctionTimestamp && len(call.Args) == 1 {
		c := call.Args[0].GetConstExpr()
		if c != nil {
			value, err := time.Parse(time.RFC3339Nano, c.GetStringValue())
			if err == nil {
				return Operand{Value: value}, "time", nil
			}
		}
	}
	return Operand{}, "", fmt.Errorf("unsupported filter expression")
}
func (o Operand) value(value func(string) any) any {
	if o.Field != "" {
		return value(o.Field)
	}
	return o.Value
}

// Matches evaluates a filter against values supplied by the caller.
func (p *Predicate) Matches(value func(string) any) bool {
	if value == nil {
		return false
	}
	switch p.Op {
	case "true":
		return true
	case "and":
		for _, c := range p.Children {
			if !c.Matches(value) {
				return false
			}
		}
		return true
	case "or":
		for _, c := range p.Children {
			if c.Matches(value) {
				return true
			}
		}
		return false
	case "not":
		return !p.Children[0].Matches(value)
	}
	left, right := p.Left.value(value), p.Right.value(value)
	if p.Op == "contains" {
		return strings.Contains(left.(string), right.(string))
	}
	var order int
	switch l := left.(type) {
	case int64:
		order = cmp.Compare(l, right.(int64))
	case string:
		order = cmp.Compare(l, right.(string))
	case bool:
		r := right.(bool)
		if l != r {
			if l {
				order = 1
			} else {
				order = -1
			}
		}
	case time.Time:
		order = l.Compare(right.(time.Time))
	}
	switch p.Op {
	case "=":
		return order == 0
	case "!=":
		return order != 0
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	}
	return false
}

// WithStringEquals adds a mandatory equality constraint without changing the input
// filter. The entire original expression is ANDed, including any OR branches.
func WithStringEquals(f aip.Filter, field, value string) (aip.Filter, error) {
	if f.CheckedExpr.GetExpr() == nil {
		declarations, err := aip.NewDeclarations(aip.DeclareStandardFunctions(), aip.DeclareIdent(field, aip.TypeString))
		if err != nil {
			return aip.Filter{}, err
		}
		return aip.ParseFilter(stringFilter(fmt.Sprintf("%s = %q", field, value)), declarations)
	}
	return f.WithMacros(func(cursor *aip.Cursor) {
		if _, hasParent := cursor.Parent(); hasParent {
			return
		}
		cursor.ReplaceWithDeclarations(
			aip.And(proto.CloneOf(cursor.Expr()), aip.Equals(aip.Text(field), aip.String(value))),
			[]aip.DeclarationOption{aip.DeclareIdent(field, aip.TypeString)},
		)
	})
}

// WithIntEquals adds a mandatory integer equality, preserving OR grouping.
func WithIntEquals(f aip.Filter, field string, value int64) (aip.Filter, error) {
	declaration := aip.DeclareIdent(field, aip.TypeInt)
	if f.CheckedExpr.GetExpr() == nil {
		declarations, err := aip.NewDeclarations(aip.DeclareStandardFunctions(), declaration)
		if err != nil {
			return aip.Filter{}, err
		}
		return aip.ParseFilter(stringFilter(fmt.Sprintf("%s = %d", field, value)), declarations)
	}
	return f.WithMacros(func(cursor *aip.Cursor) {
		if _, hasParent := cursor.Parent(); hasParent {
			return
		}
		literal := aip.Int(value)
		cursor.ReplaceWithDeclarations(
			aip.And(proto.CloneOf(cursor.Expr()), aip.Equals(aip.Text(field), literal)),
			[]aip.DeclarationOption{declaration},
		)
	})
}

type stringFilter string

func (f stringFilter) GetFilter() string { return string(f) }

// RenameFields translates checked API identifiers without rewriting literals.
func RenameFields(f aip.Filter, names map[string]string) (aip.Filter, error) {
	if f.CheckedExpr.GetExpr() == nil {
		return f, nil
	}
	return f.WithMacros(func(cursor *aip.Cursor) {
		ident := cursor.Expr().GetIdentExpr()
		if ident == nil {
			return
		}
		if name, ok := names[ident.Name]; ok {
			cursor.ReplaceWithDeclarations(aip.Text(name), []aip.DeclarationOption{aip.DeclareIdent(name, f.CheckedExpr.TypeMap[cursor.Expr().GetId()])})
		}
	})
}
