package validate

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	annotations "github.com/go-kratos/kratos-layout/pkg/validate/validatepb"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type maskRule struct {
	mask, object protoreflect.FieldDescriptor
	paths        []string
}
type compiledMask struct {
	rule *maskRule
	err  error
}

var masks sync.Map

func behavior(f protoreflect.FieldDescriptor, want api.FieldBehavior) bool {
	values, _ := proto.GetExtension(f.Options(), api.E_FieldBehavior).([]api.FieldBehavior)
	return slices.Contains(values, want)
}
func delegated(f protoreflect.FieldDescriptor) bool {
	value, _ := proto.GetExtension(f.Options(), annotations.E_Delegated).(bool)
	return value
}
func maskFor(d protoreflect.MessageDescriptor) (*maskRule, error) {
	if cached, ok := masks.Load(d); ok {
		c := cached.(compiledMask)
		return c.rule, c.err
	}
	rule, err := compileMask(d)
	masks.Store(d, compiledMask{rule, err})
	return rule, err
}
func compileMask(d protoreflect.MessageDescriptor) (*maskRule, error) {
	f := d.Fields().ByName("update_mask")
	if f == nil || f.Message() == nil || f.Message().FullName() != "google.protobuf.FieldMask" {
		return nil, nil
	}
	if delegated(f) {
		return nil, nil
	}
	if f.IsList() || !proto.HasExtension(f.Options(), annotations.E_Fieldmask) {
		return nil, fmt.Errorf("%s: update_mask needs a fieldmask annotation", d.FullName())
	}
	opt := proto.GetExtension(f.Options(), annotations.E_Fieldmask).(*annotations.FieldMaskRule)
	target := d.Fields().ByName(protoreflect.Name(opt.GetObject()))
	if target == nil || target.Message() == nil || target.IsList() || target.IsMap() || delegated(target) {
		return nil, fmt.Errorf("%s: invalid fieldmask object", d.FullName())
	}
	rule := &maskRule{mask: f, object: target, paths: slices.Clone(opt.GetRules())}
	if len(rule.paths) == 0 {
		return nil, fmt.Errorf("%s: empty fieldmask rules", d.FullName())
	}
	for _, path := range rule.paths {
		leaf, readonly, err := maskPath(target.Message(), path)
		if err != nil || readonly || behavior(leaf, api.FieldBehavior_IDENTIFIER) || behavior(leaf, api.FieldBehavior_IMMUTABLE) {
			return nil, fmt.Errorf("%s: invalid mutable path %q", d.FullName(), path)
		}
	}
	return rule, nil
}
func maskPath(d protoreflect.MessageDescriptor, path string) (protoreflect.FieldDescriptor, bool, error) {
	var f protoreflect.FieldDescriptor
	readonly := false
	parts := strings.Split(path, ".")
	for i, part := range parts {
		f = d.Fields().ByName(protoreflect.Name(part))
		if f == nil {
			return nil, false, fmt.Errorf("update_mask.paths: unknown path %q", path)
		}
		readonly = readonly || behavior(f, api.FieldBehavior_OUTPUT_ONLY)
		if i < len(parts)-1 {
			if f.Message() == nil || f.IsList() || f.IsMap() {
				return nil, false, fmt.Errorf("update_mask.paths: invalid path %q", path)
			}
			d = f.Message()
		}
	}
	return f, readonly, nil
}

// UpdatePaths resolves the effective mutable paths without changing the request.
// A non-nil empty result is an explicit no-op, distinct from a full domain update.
func UpdatePaths(req proto.Message) ([]string, error) {
	if req == nil {
		return nil, fmt.Errorf("missing update request")
	}
	ref := req.ProtoReflect()
	rule, err := maskFor(ref.Descriptor())
	if err != nil {
		return nil, err
	}
	if rule == nil {
		return nil, fmt.Errorf("request has no update mask policy")
	}
	return rule.resolve(ref)
}
func (r *maskRule) resolve(ref protoreflect.Message) ([]string, error) {
	if !ref.Has(r.object) {
		return nil, fmt.Errorf("%s: target object is required", r.object.Name())
	}
	object := ref.Get(r.object).Message()
	paths := make([]string, 0)
	if !ref.Has(r.mask) {
		for _, path := range r.paths {
			if populated(object, path) {
				paths = append(paths, path)
			}
		}
		return paths, nil
	}
	mask := ref.Get(r.mask).Message()
	values := mask.Get(mask.Descriptor().Fields().ByName("paths")).List()
	if values.Len() == 1 && values.Get(0).String() == "*" {
		return slices.Clone(r.paths), nil
	}
	for i := 0; i < values.Len(); i++ {
		path := values.Get(i).String()
		_, readonly, err := maskPath(object.Descriptor(), path)
		if err != nil {
			return nil, err
		}
		if readonly {
			continue
		}
		if !slices.Contains(r.paths, path) {
			return nil, fmt.Errorf("update_mask.paths: path %q is not mutable", path)
		}
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil
}
func populated(ref protoreflect.Message, path string) bool {
	parts := strings.SplitN(path, ".", 2)
	f := ref.Descriptor().Fields().ByName(protoreflect.Name(parts[0]))
	if !ref.Has(f) {
		return false
	}
	if len(parts) == 1 {
		return true
	}
	return populated(ref.Get(f).Message(), parts[1])
}
