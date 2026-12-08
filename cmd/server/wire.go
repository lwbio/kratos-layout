//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/server"

	"github.com/google/wire"
)

// wireApp init kratos application.
func wireApp(*conf.Server, *conf.Data, *conf.Service, *slog.Logger) (*startup, func(), error) {
	panic(wire.Build(newTodoService, server.ProviderSet, data.ProviderSet, biz.ProviderSet, wire.Bind(new(server.PubSubClient), new(*data.Data)), wire.Bind(new(server.ReadyChecker), new(*data.Data)), wire.Bind(new(server.MCPClient), new(*data.Data)), newApp, wire.Struct(new(startup), "*")))
}
