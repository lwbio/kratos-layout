package server

import (
	"context"
	"log/slog"
	nethttp "net/http"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/gdsoumya/protomcp/pkg/protomcp"
	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"github.com/go-kratos/kratos-layout/pkg/validate"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// NewHTTPServer new an HTTP server.
func NewHTTPServer(c *conf.Server, todo *service.TodoService, mcp *protomcp.Server, health ReadyChecker, d *data.Data) *http.Server {
	var opts = []http.ServerOption{
		// Preserve request cancellation for streams; apply the configured timeout
		// only to unary operations below.
		http.Timeout(0),
		http.Filter(observeHTTP),
		http.Middleware(
			recovery.Recovery(),
			unaryTimeout(c),
			validate.Validator(),
			idem.Server(d.Cache(), idem.WithOperations(v1.OperationTodoServiceCreateTodo, v1.OperationTodoServiceUpdateTodo, v1.OperationTodoServiceDeleteTodo)),
		),
	}
	if c.Http.Network != "" {
		opts = append(opts, http.Network(c.Http.Network))
	}
	if c.Http.Addr != "" {
		opts = append(opts, http.Address(c.Http.Addr))
	}
	srv := http.NewServer(opts...)
	v1.RegisterTodoServiceHTTPServer(srv, todo)
	srv.Handle("/metrics", promhttp.Handler())
	srv.HandleFunc("/healthz", func(w nethttp.ResponseWriter, r *nethttp.Request) { w.WriteHeader(nethttp.StatusOK) })
	srv.HandleFunc("/readyz", func(w nethttp.ResponseWriter, r *nethttp.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if health == nil {
			nethttp.Error(w, "dependencies unavailable", nethttp.StatusServiceUnavailable)
			return
		}
		if err := health.Ready(ctx); err != nil {
			nethttp.Error(w, err.Error(), nethttp.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(nethttp.StatusOK)
	})
	if mcp != nil {
		srv.Handle("/mcp", mcp)
	}
	return srv
}

func unaryTimeout(c *conf.Server) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if tr, ok := transport.FromServerContext(ctx); ok &&
				(tr.Operation() == v1.OperationTodoServiceWatchTodos || tr.Operation() == v1.OperationTodoServiceSyncTodos) {
				return next(ctx, req)
			}
			if timeout := c.GetHttp().GetTimeout().AsDuration(); timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			return next(ctx, req)
		}
	}
}

// ReadyChecker is implemented by Data and bound only in cmd.
type ReadyChecker interface{ Ready(context.Context) error }

// Wrap the HTTP router, including raw MCP handlers. httpsnoop preserves streaming
// interfaces (Flush, Hijack and ResponseController) used by Watch/Sync.
func observeHTTP(next nethttp.Handler) nethttp.Handler {
	handler := otelhttp.NewHandler(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		result := httpsnoop.CaptureMetrics(next, w, r)
		// Deliberately omit bodies, query strings and resource IDs from access logs.
		endpoint := "api"
		if r.URL.Path == "/mcp" {
			endpoint = "mcp"
		}
		slog.InfoContext(r.Context(), "http request", "endpoint", endpoint, "method", r.Method,
			"status", result.Code, "duration", result.Duration, "bytes", result.Written)
	}), "http.server")
	return nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		switch r.URL.Path {
		case "/metrics", "/healthz", "/readyz":
			next.ServeHTTP(w, r)
		default:
			handler.ServeHTTP(w, r)
		}
	})
}
