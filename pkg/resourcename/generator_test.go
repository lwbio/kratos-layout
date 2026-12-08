package resourcename

import (
	"bytes"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"strings"
	"testing"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

func fixture(pattern string) *descriptorpb.FileDescriptorProto {
	opts := &descriptorpb.FileOptions{GoPackage: proto.String("example.org/api;api")}
	proto.SetExtension(opts, annotations.E_ResourceDefinition, []*annotations.ResourceDescriptor{{Type: "example.org/Config", Pattern: []string{pattern}, Singular: "config", Plural: "configs"}})
	ref := &descriptorpb.FieldOptions{}
	proto.SetExtension(ref, annotations.E_ResourceReference, &annotations.ResourceReference{Type: "example.org/Config"})
	return &descriptorpb.FileDescriptorProto{Name: proto.String("config.proto"), Package: proto.String("example"), Syntax: proto.String("proto3"), Options: opts,
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("GetConfigRequest"), Field: []*descriptorpb.FieldDescriptorProto{{Name: proto.String("name"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Options: ref}}}}}
}

func generate(t *testing.T, files []*descriptorpb.FileDescriptorProto, targets ...string) (string, string, error) {
	t.Helper()
	p, err := (protogen.Options{}).New(&pluginpb.CodeGeneratorRequest{ProtoFile: files, FileToGenerate: targets})
	if err != nil {
		t.Fatal(err)
	}
	var warnings bytes.Buffer
	err = Generate(p, &warnings)
	if err != nil {
		return "", warnings.String(), err
	}
	response := p.Response()
	if response.GetError() != "" {
		t.Fatal(response.GetError())
	}
	var source strings.Builder
	for _, f := range response.File {
		source.WriteString(f.GetContent())
	}
	return source.String(), warnings.String(), nil
}

func TestGeneratorStandaloneAndSingleton(t *testing.T) {
	source, warnings, err := generate(t, []*descriptorpb.FileDescriptorProto{fixture("projects/{project}/config")}, "config.proto")
	if err != nil || warnings != "" {
		t.Fatalf("%v %s", err, warnings)
	}
	fs := token.NewFileSet()
	generated, err := parser.ParseFile(fs, "config_resource.pb.go", source, 0)
	if err != nil {
		t.Fatal(err)
	}
	stub, err := parser.ParseFile(fs, "stub.go", "package api; type GetConfigRequest struct {Name string}; func(r *GetConfigRequest)GetName()string{if r==nil{return string([]byte{})};return r.Name}", 0)
	if err != nil {
		t.Fatal(err)
	}
	cfg := types.Config{Importer: importer.Default()}
	if _, err = cfg.Check("example.org/api", fs, []*ast.File{generated, stub}, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(source, "ParseNameResource") || !strings.Contains(source, "Project string") {
		t.Fatal(source)
	}
}

func TestUnsupportedResourcesAndCollisions(t *testing.T) {
	for _, pattern := range []string{"projects/{project}/configs/{project}", "projects/{project_id}/config", "projects/{string}/config", "projects/{validate}/config", "projects/{project}/configs/{config=*}", "/projects/{project}", "projects/{project}/projects/{other}"} {
		t.Run(pattern, func(t *testing.T) {
			_, _, err := generate(t, []*descriptorpb.FileDescriptorProto{fixture(pattern)}, "config.proto")
			if err == nil {
				t.Fatal("accepted invalid definition")
			}
		})
	}
	for _, symbol := range []string{"ConfigName", "ParseConfigName"} {
		f := fixture("projects/{project}/config")
		f.MessageType = append(f.MessageType, &descriptorpb.DescriptorProto{Name: proto.String(symbol)})
		if _, _, err := generate(t, []*descriptorpb.FileDescriptorProto{f}, "config.proto"); err == nil {
			t.Fatal("accepted collision", symbol)
		}
	}
	f := fixture("projects/{project}/config")
	f.MessageType[0].Field = append(f.MessageType[0].Field, &descriptorpb.FieldDescriptorProto{Name: proto.String("parse_name_resource"), Number: proto.Int32(2), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()})
	if _, _, err := generate(t, []*descriptorpb.FileDescriptorProto{f}, "config.proto"); err == nil {
		t.Fatal("accepted method collision")
	}
	f = fixture("projects/{project}/config")
	d := proto.GetExtension(f.Options, annotations.E_ResourceDefinition).([]*annotations.ResourceDescriptor)[0]
	d.Pattern = append(d.Pattern, "folders/{folder}/config")
	if _, _, err := generate(t, []*descriptorpb.FileDescriptorProto{f}, "config.proto"); err == nil {
		t.Fatal("accepted multiple patterns")
	}
}

func TestUnsupportedReferencesAreSkipped(t *testing.T) {
	for _, kind := range []string{"unknown", "wildcard", "child", "repeated", "external", "dependency"} {
		t.Run(kind, func(t *testing.T) {
			f := fixture("projects/{project}/config")
			field := f.MessageType[0].Field[0]
			ref := proto.GetExtension(field.Options, annotations.E_ResourceReference).(*annotations.ResourceReference)
			files := []*descriptorpb.FileDescriptorProto{f}
			targets := []string{"config.proto"}
			switch kind {
			case "unknown":
				ref.Type = "example.org/Missing"
			case "wildcard":
				ref.Type = "*"
			case "child":
				ref.Type = ""
				ref.ChildType = "example.org/Config"
			case "repeated":
				field.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
			case "external", "dependency":
				other := fixture("projects/{project}/config")
				other.Name = proto.String("other.proto")
				other.Package = proto.String("other")
				other.Options.GoPackage = proto.String("example.org/other;other")
				other.MessageType = nil
				proto.ClearExtension(f.Options, annotations.E_ResourceDefinition)
				files = append([]*descriptorpb.FileDescriptorProto{other}, files...)
				if kind == "external" {
					targets = append(targets, "other.proto")
				} else {
					d := proto.GetExtension(other.Options, annotations.E_ResourceDefinition).([]*annotations.ResourceDescriptor)[0]
					d.Pattern = append(d.Pattern, "folders/{folder}/config")
				}
			}
			source, warnings, err := generate(t, files, targets...)
			if err != nil || warnings == "" || strings.Contains(source, "ParseNameResource") {
				t.Fatalf("%v %s %s", err, warnings, source)
			}
		})
	}
}

func TestGeneratedResourceRoundTrip(t *testing.T) {
	for _, project := range []string{"default", "-", "123", "a.b"} {
		name := &v1.TodoName{Project: project, Todo: "item"}
		if err := name.Validate(); err != nil {
			t.Fatal(err)
		}
		parsed, err := v1.ParseTodoName(name.String())
		if err != nil || *parsed != *name {
			t.Fatalf("%v %v", parsed, err)
		}
	}
	for _, raw := range []string{"", "/projects/a/todos/b", "projects/a/todos/b/", "projects//todos/b", "projects/a/tasks/b", "//example.org/projects/a/todos/b"} {
		if _, err := v1.ParseTodoName(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
	var name *v1.TodoName
	if name.String() != "" || name.Validate() == nil {
		t.Fatal("nil contract")
	}
	if (&v1.TodoName{Project: "a/b", Todo: "c"}).Validate() == nil {
		t.Fatal("accepted slash")
	}
	var request *v1.DeleteTodoRequest
	if _, err := request.ParseNameResource(); err == nil {
		t.Fatal("nil request accepted")
	}
	if _, err := (&v1.SyncTodosRequest{}).ParseNameResource(); err == nil {
		t.Fatal("empty optional accepted")
	}
	parent, err := (&v1.ListTodosRequest{Parent: "projects/-"}).ParseParentResource()
	if err != nil || parent.Project != "-" {
		t.Fatalf("%v %v", parent, err)
	}
}

func TestReferencesAcrossTargetFiles(t *testing.T) {
	definition := fixture("projects/{project}/config")
	definition.MessageType = nil
	request := fixture("projects/{project}/config")
	request.Name = proto.String("request.proto")
	proto.ClearExtension(request.Options, annotations.E_ResourceDefinition)
	source, warnings, err := generate(t, []*descriptorpb.FileDescriptorProto{definition, request}, "config.proto", "request.proto")
	if err != nil || warnings != "" || !strings.Contains(source, "ParseNameResource") {
		t.Fatalf("%v %s", err, warnings)
	}
	// Same Go package is insufficient when its definition is not being generated.
	source, warnings, err = generate(t, []*descriptorpb.FileDescriptorProto{definition, request}, "request.proto")
	if err != nil || warnings == "" || strings.Contains(source, "ParseNameResource") {
		t.Fatalf("%v %s", err, warnings)
	}
}
