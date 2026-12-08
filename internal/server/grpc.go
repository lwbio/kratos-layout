package server

import (
	"context"
	"log/slog"
	"time"

	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"github.com/go-kratos/kratos-layout/pkg/validate"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	grpcapi "google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/transport/grpc"
)

// NewGRPCServer new a gRPC server.
func NewGRPCServer(c *conf.Server, todo *service.TodoService, d *data.Data) *grpc.Server {
	var opts = []grpc.ServerOption{
		grpc.Options(grpcapi.StatsHandler(otelgrpc.NewServerHandler()),
			grpcapi.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpcapi.UnaryServerInfo, handler grpcapi.UnaryHandler) (any, error) {
				start := time.Now()
				reply, err := handler(ctx, req)
				slog.InfoContext(ctx, "grpc request", "operation", info.FullMethod, "code", status.Code(err).String(), "duration", time.Since(start))
				return reply, err
			}),
			grpcapi.ChainStreamInterceptor(validate.StreamInterceptor(), func(srv any, stream grpcapi.ServerStream, info *grpcapi.StreamServerInfo, handler grpcapi.StreamHandler) error {
				start := time.Now()
				err := handler(srv, stream)
				slog.InfoContext(stream.Context(), "grpc stream", "operation", info.FullMethod, "code", status.Code(err).String(), "duration", time.Since(start))
				return err
			})),
		grpc.Middleware(
			recovery.Recovery(),
			validate.Validator(),
			idem.Server(
				d.Cache(),
				idem.WithOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo),
			),
		),
	}
	if c.Grpc.Network != "" {
		opts = append(opts, grpc.Network(c.Grpc.Network))
	}
	if c.Grpc.Addr != "" {
		opts = append(opts, grpc.Address(c.Grpc.Addr))
	}
	if c.Grpc.Timeout != nil {
		opts = append(opts, grpc.Timeout(c.Grpc.Timeout.AsDuration()))
	}
	srv := grpc.NewServer(opts...)
	v1.RegisterTodoServiceServer(srv, todo)
	return srv
}
