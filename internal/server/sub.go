package server

import (
	"fmt"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/go-kratos/kratos-layout/pkg/pubsub"
)

// PubSubClient is supplied by data through Wire in cmd; server does not own it.
// A distinct input type also avoids registering two *pubsub.Runtime providers.
type PubSubClient interface {
	PubSubRuntime() *pubsub.Runtime
}

// NewSubServer registers handlers and lets Kratos manage subscriber lifecycle.
func NewSubServer(client PubSubClient, c *conf.Data, svc *service.TodoService) (*pubsub.Subscriber, error) {
	mc := c.GetMessaging()
	if mc.GetInstanceId() == "" {
		return nil, fmt.Errorf("messaging.instance_id must be unique per running instance and stable across restarts")
	}
	runtime := client.PubSubRuntime()
	subscriber, err := pubsub.NewSubscriber(runtime)
	if err != nil {
		return nil, err
	}
	// Each business event has a separate durable subscription per instance.
	options := func(event string) []pubsub.SubscriptionOption {
		return []pubsub.SubscriptionOption{pubsub.WithSubscription("todo-watch." + mc.GetInstanceId() + "." + event), pubsub.WithConcurrency(1, 16)}
	}
	if err := subscriber.Subscribe(svc.DoSomethingOnTodoCreated, v1.Event_EVENT_TODO_CREATED, options("created")...); err != nil {
		return nil, err
	}
	if err := subscriber.Subscribe(svc.DoSomethingOnTodoUpdated, v1.Event_EVENT_TODO_UPDATED, options("updated")...); err != nil {
		return nil, err
	}
	if err := subscriber.Subscribe(svc.DoSomethingOnTodoDeleted, v1.Event_EVENT_TODO_DELETED, options("deleted")...); err != nil {
		return nil, err
	}
	return subscriber, nil
}
