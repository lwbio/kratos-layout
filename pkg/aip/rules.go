package aip

import (
	"fmt"
	"strings"
	"sync"

	"github.com/go-kratos/kratos-layout/pkg/aip/aippb"
	"go.einride.tech/aip/filtering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type listRules struct {
	filter *filtering.Declarations
	order  []string
}

// Descriptor identity avoids collisions between different dynamic schemas.
var ruleCache sync.Map

func rulesFor(md protoreflect.MessageDescriptor) (*listRules, error) {
	if cached, ok := ruleCache.Load(md); ok {
		return cached.(*listRules), nil
	}
	rules, err := buildRules(md)
	if err != nil {
		return nil, err
	}
	actual, _ := ruleCache.LoadOrStore(md, rules)
	return actual.(*listRules), nil
}

func buildRules(md protoreflect.MessageDescriptor) (*listRules, error) {
	for name, kind := range map[protoreflect.Name]protoreflect.Kind{
		"page_size": protoreflect.Int32Kind, "page_token": protoreflect.StringKind,
		"filter": protoreflect.StringKind, "order_by": protoreflect.StringKind,
	} {
		fd := md.Fields().ByName(name)
		if fd == nil || fd.IsList() || fd.IsMap() || fd.Kind() != kind {
			return nil, fmt.Errorf("%s.%s: invalid list field", md.FullName(), name)
		}
	}
	filterFields, filterTypes, err := fieldRules(md.Fields().ByName("filter"), aippb.E_Filtering)
	if err != nil {
		return nil, err
	}
	opts := []filtering.DeclarationOption{filtering.DeclareStandardFunctions()}
	for i, name := range filterFields {
		opts = append(opts, filtering.DeclareIdent(name, filterTypes[i]))
	}
	declarations, err := filtering.NewDeclarations(opts...)
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}
	orderFields, _, err := fieldRules(md.Fields().ByName("order_by"), aippb.E_Ordering)
	if err != nil {
		return nil, err
	}
	return &listRules{filter: declarations, order: orderFields}, nil
}

func fieldRules(fd protoreflect.FieldDescriptor, extension protoreflect.ExtensionType) ([]string, []*expr.Type, error) {
	rule, _ := proto.GetExtension(fd.Options(), extension).(*aippb.FieldsRule)
	if rule.GetResource() == "" || len(rule.GetFields()) == 0 {
		return nil, nil, fmt.Errorf("%s: resource and fields are required", fd.FullName())
	}
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(rule.Resource))
	if err != nil {
		return nil, nil, fmt.Errorf("%s: unknown resource %q", fd.FullName(), rule.Resource)
	}
	resource, ok := descriptor.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, nil, fmt.Errorf("%s: resource must be a message", fd.FullName())
	}
	types := make([]*expr.Type, 0, len(rule.Fields))
	seen := make(map[string]bool)
	for _, path := range rule.Fields {
		if seen[path] {
			return nil, nil, fmt.Errorf("%s: duplicate path %q", fd.FullName(), path)
		}
		seen[path] = true
		typ, err := pathType(resource, path)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", fd.FullName(), err)
		}
		types = append(types, typ)
	}
	return rule.Fields, types, nil
}

func pathType(md protoreflect.MessageDescriptor, path string) (*expr.Type, error) {
	parts := strings.Split(path, ".")
	for i, part := range parts {
		fd := md.Fields().ByName(protoreflect.Name(part))
		if fd == nil || fd.IsList() || fd.IsMap() {
			break
		}
		if i < len(parts)-1 {
			if fd.Kind() != protoreflect.MessageKind {
				break
			}
			md = fd.Message()
			continue
		}
		switch fd.Kind() {
		case protoreflect.StringKind:
			return filtering.TypeString, nil
		case protoreflect.BoolKind:
			return filtering.TypeBool, nil
		case protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind, protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
			return filtering.TypeInt, nil
		case protoreflect.FloatKind, protoreflect.DoubleKind:
			return filtering.TypeFloat, nil
		case protoreflect.MessageKind:
			switch fd.Message().FullName() {
			case "google.protobuf.Timestamp":
				return filtering.TypeTimestamp, nil
			case "google.protobuf.Duration":
				return filtering.TypeDuration, nil
			}
		}
		break
	}
	return nil, fmt.Errorf("unsupported field path or type %q", path)
}
