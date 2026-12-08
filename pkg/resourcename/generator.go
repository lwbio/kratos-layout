// Package resourcename generates Go helpers from google.api resource annotations.
package resourcename

import (
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/pluginpb"
)

type segment struct{ literal, field string }
type resource struct {
	descriptor *annotations.ResourceDescriptor
	file       *protogen.File
	name       string
	segments   []segment
}
type method struct {
	message  *protogen.Message
	field    *protogen.Field
	resource *resource
}
type output struct {
	resources []*resource
	methods   []method
}

var (
	variableRE = regexp.MustCompile("^[a-z][a-z0-9]*(_[a-z0-9]+)*$")
	literalRE  = regexp.MustCompile("^[a-z][a-zA-Z0-9]*$")
	typeRE     = regexp.MustCompile("^[a-z][a-z0-9.-]*/[A-Z][a-zA-Z0-9]*$")
)

func exported(s string) string {
	parts := strings.Split(s, "_")
	for i := range parts {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

func lowerCamel(kind string) string {
	end := 1
	for end < len(kind) && kind[end] >= 'A' && kind[end] <= 'Z' {
		if end+1 < len(kind) && kind[end+1] >= 'a' && kind[end+1] <= 'z' {
			break
		}
		end++
	}
	return strings.ToLower(kind[:end]) + kind[end:]
}

func parseResource(f *protogen.File, d *annotations.ResourceDescriptor, message *protogen.Message) (*resource, error) {
	invalid := func(reason string) (*resource, error) {
		return nil, fmt.Errorf("%s: resource %q: %s", f.Desc.Path(), d.GetType(), reason)
	}
	if !typeRE.MatchString(d.GetType()) {
		return invalid("invalid resource type")
	}
	kind := strings.Split(d.Type, "/")[1]
	if len(kind) > 100 || (message != nil && string(message.Desc.Name()) != kind) {
		return invalid("resource kind must match message name and be at most 100 characters")
	}
	if d.GetSingular() != lowerCamel(kind) || !literalRE.MatchString(d.GetPlural()) {
		return invalid("singular must match the resource kind in lower camel case; plural must be a lower camel case identifier")
	}
	if len(d.Pattern) != 1 {
		return invalid("only one pattern is supported")
	}
	r := &resource{descriptor: d, file: f, name: kind + "Name"}
	fields := map[string]bool{"String": true, "Validate": true}
	variables := map[string]bool{}
	literals := map[string]bool{}
	for _, part := range strings.Split(d.Pattern[0], "/") {
		if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
			v := part[1 : len(part)-1]
			field := exported(v)
			if !variableRE.MatchString(v) || strings.HasSuffix(v, "_id") || variables[v] || fields[field] {
				return invalid("invalid, repeated, or conflicting variable " + part)
			}
			variables[v], fields[field] = true, true
			r.segments = append(r.segments, segment{field: field})
		} else {
			if !literalRE.MatchString(part) || literals[part] {
				return invalid("invalid or repeated literal " + part)
			}
			literals[part] = true
			r.segments = append(r.segments, segment{literal: part})
		}
	}
	// Static suffixes (singletons) are valid; the path must still start with a literal.
	if len(r.segments) == 0 || r.segments[0].literal == "" {
		return invalid("pattern must start with a literal")
	}
	return r, nil
}

func walk(messages []*protogen.Message, visit func(*protogen.Message)) {
	for _, m := range messages {
		if !m.Desc.IsMapEntry() {
			visit(m)
		}
		walk(m.Messages, visit)
	}
}

// Generate writes helpers only for target files. Unsupported references produce
// diagnostics, while unsupported target resource definitions fail generation.
func Generate(p *protogen.Plugin, warnings io.Writer) error {
	p.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
	if warnings == nil {
		warnings = io.Discard
	}
	g := &generation{
		symbols:   map[protogen.GoImportPath]map[string]bool{},
		resources: map[string][]*resource{},
		outputs:   map[*protogen.File]*output{},
		warnings:  warnings,
	}
	g.indexSymbols(p)
	for _, f := range p.Files {
		if f.Generate {
			if err := g.collectResources(f); err != nil {
				return err
			}
		}
	}
	for _, f := range p.Files {
		if f.Generate {
			if err := g.collectMethods(f); err != nil {
				return err
			}
		}
	}
	for _, f := range p.Files {
		if f.Generate {
			g.emitFile(p, f)
		}
	}
	return nil
}

type generation struct {
	symbols   map[protogen.GoImportPath]map[string]bool
	resources map[string][]*resource
	outputs   map[*protogen.File]*output
	warnings  io.Writer
}

func (g *generation) reserve(f *protogen.File, name string) error {
	if g.symbols[f.GoImportPath] == nil {
		g.symbols[f.GoImportPath] = map[string]bool{}
	}
	if g.symbols[f.GoImportPath][name] {
		return fmt.Errorf("%s: Go symbol collision: %s", f.Desc.Path(), name)
	}
	g.symbols[f.GoImportPath][name] = true
	return nil
}

func (g *generation) indexSymbols(p *protogen.Plugin) {
	for _, f := range p.Files {
		for _, e := range f.Enums {
			_ = g.reserve(f, e.GoIdent.GoName)
			for _, v := range e.Values {
				_ = g.reserve(f, v.GoIdent.GoName)
			}
		}
		walk(f.Messages, func(m *protogen.Message) {
			_ = g.reserve(f, m.GoIdent.GoName)
			for _, e := range m.Enums {
				_ = g.reserve(f, e.GoIdent.GoName)
				for _, v := range e.Values {
					_ = g.reserve(f, v.GoIdent.GoName)
				}
			}
			for _, field := range m.Fields {
				if field.Oneof != nil && !field.Oneof.Desc.IsSynthetic() {
					_ = g.reserve(f, field.GoIdent.GoName)
				}
			}
		})
	}
}
func (g *generation) collectResources(f *protogen.File) error {
	out := &output{}
	g.outputs[f] = out
	var firstErr error
	add := func(d *annotations.ResourceDescriptor, m *protogen.Message) {
		if firstErr != nil {
			return
		}
		r, err := parseResource(f, d, m)
		if err != nil {
			firstErr = err
			return
		}
		if err = g.reserve(f, r.name); err == nil {
			err = g.reserve(f, "Parse"+r.name)
		}
		if err != nil {
			firstErr = err
			return
		}
		g.resources[d.Type] = append(g.resources[d.Type], r)
		out.resources = append(out.resources, r)
	}
	if opts := f.Desc.Options(); proto.HasExtension(opts, annotations.E_ResourceDefinition) {
		for _, d := range proto.GetExtension(opts, annotations.E_ResourceDefinition).([]*annotations.ResourceDescriptor) {
			add(d, nil)
		}
	}
	walk(f.Messages, func(m *protogen.Message) {
		if opts := m.Desc.Options(); proto.HasExtension(opts, annotations.E_Resource) {
			add(proto.GetExtension(opts, annotations.E_Resource).(*annotations.ResourceDescriptor), m)
		}
	})
	if firstErr != nil {
		return firstErr
	}
	return nil
}
func (g *generation) collectMethods(f *protogen.File) error {
	var firstErr error
	walk(f.Messages, func(m *protogen.Message) {
		names := map[string]bool{"Reset": true, "String": true, "ProtoMessage": true, "ProtoReflect": true, "Descriptor": true}
		for _, field := range m.Fields {
			names[field.GoName] = true
			names["Get"+field.GoName] = true
		}
		for _, oneof := range m.Oneofs {
			names[oneof.GoName] = true
			names["Get"+oneof.GoName] = true
		}
		for _, field := range m.Fields {
			opts := field.Desc.Options()
			if !proto.HasExtension(opts, annotations.E_ResourceReference) {
				continue
			}
			ref := proto.GetExtension(opts, annotations.E_ResourceReference).(*annotations.ResourceReference)
			var candidates []*resource
			for _, r := range g.resources[ref.Type] {
				if r.file.GoImportPath == f.GoImportPath {
					candidates = append(candidates, r)
				}
			}
			if field.Desc.Kind() != protoreflect.StringKind || field.Desc.Cardinality() == protoreflect.Repeated || ref.Type == "" || ref.Type == "*" || len(candidates) != 1 {
				fmt.Fprintf(g.warnings, "resourcename: skip %s: unsupported field or resource type %q has no unambiguous generated type in this Go package\n", field.Desc.FullName(), ref.Type)
				continue
			}
			name := "Parse" + field.GoName + "Resource"
			if names[name] {
				firstErr = fmt.Errorf("%s: method collision: %s.%s", f.Desc.Path(), m.GoIdent.GoName, name)
				continue
			}
			names[name] = true
			g.outputs[f].methods = append(g.outputs[f].methods, method{m, field, candidates[0]})
		}
	})
	if firstErr != nil {
		return firstErr
	}
	return nil
}
func (plan *generation) emitFile(p *protogen.Plugin, f *protogen.File) {
	out := plan.outputs[f]
	if out == nil || len(out.resources)+len(out.methods) == 0 {
		return
	}
	g := p.NewGeneratedFile(f.GeneratedFilenamePrefix+"_resource.pb.go", f.GoImportPath)
	g.P("// Code generated by protoc-gen-go-resourcename. DO NOT EDIT.")
	g.P("// source: ", f.Desc.Path())
	g.P("package ", f.GoPackageName)
	for _, r := range out.resources {
		emitResource(g, r)
	}
	for _, m := range out.methods {
		g.P("// Parse", m.field.GoName, "Resource parses structure only; operation-specific ID rules belong to the caller.")
		g.P("func (req *", m.message.GoIdent, ") Parse", m.field.GoName, "Resource() (*", m.resource.name, ", error) {")
		g.P("return Parse", m.resource.name, "(req.Get", m.field.GoName, "())")
		g.P("}")
	}
}

func ident(pkg, name string) protogen.GoIdent {
	return protogen.GoIdent{GoImportPath: protogen.GoImportPath(pkg), GoName: name}
}

func emitResource(g *protogen.GeneratedFile, r *resource) {
	q := strconv.Quote
	g.P("// ", r.name, " is the relative resource name ", r.descriptor.Pattern[0], ".")
	g.P("type ", r.name, " struct {")
	for _, s := range r.segments {
		if s.field != "" {
			g.P(s.field, " string")
		}
	}
	g.P("}")
	g.P("func Parse", r.name, "(value string) (*", r.name, ", error) {")
	g.P("parts := ", ident("strings", "Split"), "(value, \"/\")")
	g.P("if len(parts) != ", len(r.segments), " { return nil, ", ident("fmt", "Errorf"), "(", q("invalid "+r.name+": unexpected path segments"), ") }")
	for i, s := range r.segments {
		if s.literal != "" {
			g.P("if parts[", i, "] != ", q(s.literal), " { return nil, ", ident("fmt", "Errorf"), "(", q("invalid "+r.name+": expected "+s.literal), ") }")
		}
	}
	g.P("name := &", r.name, "{")
	for i, s := range r.segments {
		if s.field != "" {
			g.P(s.field, ": parts[", i, "],")
		}
	}
	g.P("}")
	g.P("if err := name.Validate(); err != nil { return nil, err }; return name, nil")
	g.P("}")
	g.P("// Validate checks path structure, not ID formats, existence, or authorization.")
	g.P("func (n *", r.name, ") Validate() error {")
	g.P("if n == nil { return ", ident("fmt", "Errorf"), "(", q("nil "+r.name), ") }")
	for _, s := range r.segments {
		if s.field != "" {
			g.P("if n.", s.field, " == \"\" || ", ident("strings", "Contains"), "(n.", s.field, ", \"/\") { return ", ident("fmt", "Errorf"), "(", q("invalid "+r.name+"."+s.field+": expected a nonempty path segment"), ") }")
		}
	}
	g.P("return nil }")
	g.P("// String formats the name without validation. A nil receiver returns an empty string.")
	g.P("func (n *", r.name, ") String() string { if n == nil { return \"\" }; return ", ident("strings", "Join"), "([]string{")
	for _, s := range r.segments {
		if s.field != "" {
			g.P("n.", s.field, ",")
		} else {
			g.P(q(s.literal), ",")
		}
	}
	g.P("}, \"/\") }")
}
