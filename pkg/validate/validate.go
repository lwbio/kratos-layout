// Package validate executes declarative protobuf rules before business handlers.
package validate

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"buf.build/go/protovalidate"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	kratosvalidate "github.com/go-kratos/kratos/v3/middleware/validate"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"strings"
)

var engine = sync.OnceValues(func() (protovalidate.Validator, error) {
	var inputs []protoreflect.MessageDescriptor
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			methods := services.Get(i).Methods()
			for j := 0; j < methods.Len(); j++ {
				inputs = append(inputs, methods.Get(j).Input())
			}
		}
		return true
	})
	return compile(inputs)
})

// compile preflights every RPC input so invalid rules prevent startup.
func compile(inputs []protoreflect.MessageDescriptor) (protovalidate.Validator, error) {
	v, err := protovalidate.New(protovalidate.WithMessageDescriptors(inputs...), protovalidate.WithDisableLazy(), protovalidate.WithFailFast())
	if err != nil {
		return nil, err
	}
	for _, input := range inputs {
		if err := checkMasks(input, make(map[protoreflect.FullName]bool)); err != nil {
			return nil, err
		}
		err := v.Validate(dynamicpb.NewMessage(input))
		var violations *protovalidate.ValidationError
		if err != nil && !errors.As(err, &violations) {
			return nil, fmt.Errorf("%s: %w", input.FullName(), err)
		}
	}
	return v, nil
}

// Validator reuses one engine. Invalid schemas panic during server construction.
func Validator() middleware.Middleware {
	v, err := engine()
	if err != nil {
		panic(fmt.Errorf("initialize request validation: %w", err))
	}
	return kratosvalidate.Validator(func(req any) error {
		msg, ok := req.(proto.Message)
		if !ok || msg == nil || !msg.ProtoReflect().IsValid() {
			return nil
		}
		filter, err := requestFilter(msg)
		if err != nil {
			return err
		}
		err = v.Validate(msg, protovalidate.WithFilter(filter))
		if filter.err != nil {
			return filter.err
		}
		var violations *protovalidate.ValidationError
		if err != nil && !errors.As(err, &violations) {
			// Engine/schema failures are not invalid user input.
			panic(fmt.Errorf("evaluate request validation: %w", err))
		}
		return err
	})
}

type validatedStream struct {
	grpc.ServerStream
	check middleware.Handler
}

func (s *validatedStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	_, err := s.check(s.Context(), msg)
	if err != nil {
		return kerrors.FromError(err).GRPCStatus().Err()
	}
	return nil
}

// StreamInterceptor validates received messages, never outbound stream events.
func StreamInterceptor() grpc.StreamServerInterceptor {
	check := Validator()(func(context.Context, any) (any, error) { return nil, nil })
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		return next(srv, &validatedStream{ServerStream: stream, check: check})
	}
}

func checkMasks(d protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool) error {
	if seen[d.FullName()] {
		return nil
	}
	seen[d.FullName()] = true
	if _, err := maskFor(d); err != nil {
		return err
	}
	for i := 0; i < d.Fields().Len(); i++ {
		if child := d.Fields().Get(i).Message(); child != nil {
			if err := checkMasks(child, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

type selectionFilter struct {
	selected map[proto.Message]map[protoreflect.Name]bool
	err      error
}

func requestFilter(msg proto.Message) (*selectionFilter, error) {
	f := &selectionFilter{selected: make(map[proto.Message]map[protoreflect.Name]bool)}
	ref := msg.ProtoReflect()
	rule, err := maskFor(ref.Descriptor())
	if err != nil {
		return nil, err
	}
	if rule != nil {
		paths, err := rule.resolve(ref)
		if err != nil {
			return nil, err
		}
		target := ref.Get(rule.object).Message()
		f.selected[target.Interface()] = make(map[protoreflect.Name]bool)
		for _, path := range paths {
			f.selectPath(target, path)
		}
	}
	return f, nil
}
func (f *selectionFilter) selectPath(msg protoreflect.Message, path string) {
	parts := strings.SplitN(path, ".", 2)
	selected := f.selected[msg.Interface()]
	if selected == nil {
		selected = make(map[protoreflect.Name]bool)
		f.selected[msg.Interface()] = selected
	}
	selected[protoreflect.Name(parts[0])] = true
	if len(parts) > 1 {
		field := msg.Descriptor().Fields().ByName(protoreflect.Name(parts[0]))
		f.selectPath(msg.Get(field).Message(), parts[1])
	}
}
func (f *selectionFilter) ShouldValidate(msg protoreflect.Message, d protoreflect.Descriptor) bool {
	field, ok := d.(protoreflect.FieldDescriptor)
	if !ok {
		return true
	}
	if delegated(field) || behavior(field, api.FieldBehavior_OUTPUT_ONLY) {
		return false
	}
	selected, update := f.selected[msg.Interface()]
	identifier := behavior(field, api.FieldBehavior_IDENTIFIER)
	if update && !identifier && !selected[field.Name()] {
		return false
	}
	if identifier && !update && !msg.Has(field) {
		return false
	}
	if (behavior(field, api.FieldBehavior_REQUIRED) || (identifier && update)) && !msg.Has(field) && f.err == nil {
		f.err = fmt.Errorf("%s: required field is missing", field.FullName())
	}
	return true
}
