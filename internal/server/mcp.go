package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/lwbio/kit/project"

	"github.com/gdsoumya/protomcp/pkg/protomcp"
	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewMCPServer creates a handler mounted by NewHTTPServer, not a second listener.
// A nil handler means disabled. No client access occurs in that case.
func NewMCPServer(c *conf.Server, identity project.Identity) (*protomcp.Server, func(), error) {
	mc := c.GetMcp()
	if !mc.GetEnabled() {
		return nil, func() {}, nil
	}
	timeout := 5 * time.Second
	if duration := mc.GetTimeout(); duration != nil {
		if err := duration.CheckValid(); err != nil {
			return nil, nil, fmt.Errorf("invalid MCP timeout: %w", err)
		}
		timeout = duration.AsDuration()
		if timeout <= 0 {
			return nil, nil, fmt.Errorf("MCP timeout must be positive")
		}
	}
	target := strings.TrimSpace(mc.GetGrpcTarget())
	if target == "" {
		return nil, nil, fmt.Errorf("server.mcp.grpc_target is required when MCP is enabled")
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		if err := conn.Close(); err != nil {
			slog.Error("closing MCP connection", "err", err)
		}
	}
	srv := protomcp.New(identity.Name, identity.Version,
		// Keep request field validation in the upstream gRPC middleware.
		protomcp.WithToolInputValidation(false),
		// Unary tools need no persistent server-to-client stream or session state.
		protomcp.WithHTTPOptions(&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}),
		protomcp.WithToolMiddleware(mcpToolTimeout(timeout)),
		protomcp.WithToolErrorHandler(mcpToolError),
	)
	v1.RegisterTodoServiceMCPTools(srv, v1.NewTodoServiceClient(conn))
	return srv, cleanup, nil
}
func mcpToolTimeout(timeout time.Duration) protomcp.ToolMiddleware {
	return func(next protomcp.ToolHandler) protomcp.ToolHandler {
		return func(ctx context.Context, req *mcp.CallToolRequest, g *protomcp.GRPCData) (*mcp.CallToolResult, error) {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			ctx, span := otel.Tracer("github.com/go-kratos/kratos-layout/internal/server").Start(ctx, "mcp.tool")
			defer span.End()
			start := time.Now()
			result, err := next(ctx, req, g)
			outcome := "success"
			if err != nil || (result != nil && result.IsError) {
				outcome = "error"
				if err != nil {
					span.RecordError(err)
				}
				span.SetStatus(otelcodes.Error, "tool failed")
			}
			// Only registered tools reach this middleware, keeping names bounded.
			attrs := []attribute.KeyValue{attribute.String("tool", req.Params.Name), attribute.String("outcome", outcome)}
			span.SetAttributes(attrs...)
			duration, _ := otel.Meter("github.com/go-kratos/kratos-layout/internal/server").Float64Histogram("mcp.tool.duration", metric.WithUnit("s"))
			duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attrs...))
			slog.InfoContext(ctx, "mcp tool", "tool", req.Params.Name, "outcome", outcome, "duration", time.Since(start))
			return result, err
		}
	}
}

// The pinned protomcp maps deadline/cancellation to -32004/-32003, which the
// pinned MCP SDK reserves for connection closure. Keep these as tool failures
// so an upstream timeout does not masquerade as a closed MCP connection.
func mcpToolError(ctx context.Context, req *mcp.CallToolRequest, err error) (*mcp.CallToolResult, error) {
	if code := status.Code(err); code == codes.DeadlineExceeded || code == codes.Canceled {
		st := status.Convert(err)
		return &mcp.CallToolResult{
			IsError:           true,
			Content:           []mcp.Content{&mcp.TextContent{Text: st.Message()}},
			StructuredContent: map[string]any{"code": int32(st.Code()), "message": st.Message()},
		}, nil
	}
	return protomcp.DefaultToolErrorHandler(ctx, req, err)
}
