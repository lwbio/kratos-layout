package pubsub

import (
	"fmt"
	"reflect"

	annotation "github.com/go-kratos/kratos-layout/pkg/pubsub/pubsubpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// PbEvent is implemented by generated protobuf enum values, such as pb.Event.
type PbEvent = protoreflect.Enum

const protobufContentType = "application/proto"

// eventBinding is resolved once per publish or registration.
type eventBinding struct {
	operation   string
	messageName protoreflect.FullName
}

func resolveEvent(event PbEvent) (eventBinding, error) {
	var binding eventBinding
	if event == nil {
		return binding, fmt.Errorf("protobuf event is required")
	}
	v := reflect.ValueOf(event)
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return binding, fmt.Errorf("protobuf event is nil")
	}
	d := event.Descriptor()
	if d == nil || !d.FullName().IsValid() {
		return binding, fmt.Errorf("protobuf event descriptor is invalid")
	}
	values := d.Values()
	for i := 0; i < values.Len(); i++ {
		value := values.Get(i)
		if value.Number() != event.Number() {
			continue
		}
		name := protoreflect.FullName(proto.GetExtension(value.Options(), annotation.E_EventMessage).(string))
		if name != "" && !name.IsValid() {
			return binding, fmt.Errorf("invalid event message name %q", name)
		}
		if binding.operation != "" {
			if binding.messageName != name {
				return binding, fmt.Errorf("conflicting event message bindings for %s(%d)", d.FullName(), event.Number())
			}
			continue
		}
		binding = eventBinding{operation: string(d.FullName()) + "." + string(value.Name()), messageName: name}
	}
	if binding.operation == "" {
		return binding, fmt.Errorf("undefined protobuf event %s(%d)", d.FullName(), event.Number())
	}
	return binding, nil
}

func (b eventBinding) validateMessage(message proto.Message) error {
	if message == nil || !message.ProtoReflect().IsValid() {
		return fmt.Errorf("pubsub: nil protobuf message")
	}
	actual := message.ProtoReflect().Descriptor().FullName()
	if b.messageName != "" && b.messageName != actual {
		return fmt.Errorf("event %s expects %s, got %s", b.operation, b.messageName, actual)
	}
	return nil
}
