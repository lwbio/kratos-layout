package server

import (
	"context"
	"strings"
	"testing"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/go-kratos/kratos-layout/pkg/pubsub"
)

type testPubSubClient struct{ runtime *pubsub.Runtime }

func (c testPubSubClient) PubSubRuntime() *pubsub.Runtime { return c.runtime }

func TestSubServerRegistrationAndStop(t *testing.T) {
	svc := service.NewTodoService(biz.NewUsecase(nil, nil, nil, nil, nil, nil))
	config := &conf.Data{Messaging: &conf.Data_Messaging{Url: "amqp://guest:guest@localhost:5672/", Namespace: "sub-server-test", InstanceId: "instance-1"}}
	shared, err := pubsub.New(pubsub.Config{URL: config.Messaging.Url, Namespace: config.Messaging.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Stop(context.Background())
	runtime, err := NewSubServer(testPubSubClient{shared}, config, svc)
	if err != nil {
		t.Fatal(err)
	}
	// A second subscriber sees the registrations on the same runtime.
	subscriber, err := pubsub.NewSubscriber(shared)
	if err != nil {
		t.Fatal(err)
	}
	for _, register := range []func() error{
		func() error {
			return subscriber.Subscribe(svc.DoSomethingOnTodoCreated, v1.Event_EVENT_TODO_CREATED, pubsub.WithSubscription("todo-watch.instance-1.created"))
		},
		func() error {
			return subscriber.Subscribe(svc.DoSomethingOnTodoUpdated, v1.Event_EVENT_TODO_UPDATED, pubsub.WithSubscription("todo-watch.instance-1.updated"))
		},
		func() error {
			return subscriber.Subscribe(svc.DoSomethingOnTodoDeleted, v1.Event_EVENT_TODO_DELETED, pubsub.WithSubscription("todo-watch.instance-1.deleted"))
		},
	} {
		if err := register(); err == nil {
			t.Fatal("business event subscription was not registered")
		}
	}
	publisher, err := pubsub.NewPublisher(shared)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_TODO_CREATED, &v1.TodoDeletedEvent{}); err == nil || !strings.Contains(err.Error(), "expects") {
		t.Fatal("mismatched publisher payload accepted")
	}
	if err := runtime.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if shared.State() != pubsub.Closed {
		t.Fatal("subscriber shutdown did not close the shared runtime")
	}
}

func TestSubServerRequiresInstanceIdentity(t *testing.T) {
	svc := service.NewTodoService(biz.NewUsecase(nil, nil, nil, nil, nil, nil))
	if _, err := NewSubServer(testPubSubClient{}, &conf.Data{}, svc); err == nil {
		t.Fatal("missing instance identity accepted")
	}
}
