package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/internal/data"
	"github.com/go-kratos/kratos-layout/internal/service"
	"github.com/go-kratos/kratos/contrib/otel/v3/tracing"
	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/project"
	"github.com/lwbio/kit/pubsub"
	"github.com/lwbio/kit/scheduler"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	_ "go.uber.org/automaxprocs"
)

const Name = "kratos-layout"

// flagconf is the config flag.
var flagconf string

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf config.yaml")
}

func newApp(identity project.Identity, logger *slog.Logger, gs *grpc.Server, hs *http.Server, ss *pubsub.Subscriber) *kratos.App {
	return kratos.New(
		kratos.ID(identity.ID),
		kratos.Name(identity.Name),
		kratos.Version(identity.Version),
		kratos.Logger(logger),
		kratos.StopTimeout(10*time.Second),
		kratos.Server(gs, hs, ss),
	)
}

// startup is only the Wire output; main owns execution and resource cleanup.
type startup struct {
	App  *kratos.App
	Data *data.Data
}

func run(app func() error, jobs func(context.Context)) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var group errgroup.Group
	group.Go(func() error { defer cancel(); return app() })
	group.Go(func() error { jobs(ctx); return nil })
	return group.Wait()
}

func main() {
	flag.Parse()
	identity := project.NewIdentity(Name)
	logger := log.NewLogger(
		slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			AddSource: true,
			Level:     slog.LevelInfo,
		}),
		log.WithExtractor(tracing.TraceAttrs),
	).With(
		slog.String("service.id", identity.ID),
		slog.String("service.name", identity.Name),
		slog.String("service.version", identity.Version),
	)
	log.SetDefault(logger)
	c := newConfig(flagconf)
	defer c.Close()

	if err := c.Load(); err != nil {
		panic(err)
	}

	var bc conf.Bootstrap
	if err := c.Scan(&bc); err != nil {
		panic(err)
	}

	shutdown, err := initTelemetry(context.Background(), identity)
	if err != nil {
		panic(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdown(ctx); err != nil {
			logger.Error("shutting down telemetry", "err", err)
		}
	}()
	components, cleanup, err := wireApp(bc.Server, bc.Data, bc.Service, identity, logger)
	if err != nil {
		panic(err)
	}
	defer cleanup()

	// Register optional tasks here. An empty list starts no scheduler.
	tasks := []scheduler.Task{
		// SQL cleanup example: enable after migrating idempotency storage.
		// Scheduling requires Redis; SQL idempotency itself does not.
		// {Name: "clean-expired-mutations", Interval: time.Hour,
		//     Timeout: 10*time.Second, Run: func(ctx context.Context) error {
		//         return idem.CleanExpired(ctx, components.Data.DB(ctx), time.Now())
		//     }},
	}
	if len(tasks) == 0 {
		if err := components.App.Run(); err != nil {
			panic(err)
		}
		return
	}
	jobs, err := scheduler.New(components.Data.Cache(), identity.Name+":scheduler", logger, tasks...)
	if err != nil {
		panic(err)
	}
	if err := run(components.App.Run, jobs.Run); err != nil {
		panic(err)
	}
}

func newConfig(path string) config.Config {
	return config.New(
		// MCP_ENABLED is supplied through a placeholder and must resolve to a bool.
		config.WithResolveActualTypes(true),
		config.WithSource(file.NewSource(path), env.NewSource("KRATOS")),
	)
}

// Providers must exist before Wire constructs clients and the pubsub runtime.
// OTLP uses the standard OTEL_EXPORTER_OTLP[_TRACES]_* environment variables.
func initTelemetry(ctx context.Context, identity project.Identity) (func(context.Context) error, error) {
	res, err := resource.New(ctx, resource.WithFromEnv(), resource.WithAttributes(
		attribute.String("service.name", identity.Name), attribute.String("service.version", identity.Version),
		attribute.String("service.instance.id", identity.ID)))
	if err != nil {
		return nil, err
	}
	reader, err := prometheus.New()
	if err != nil {
		return nil, err
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(reader))
	opts := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" || os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != "" {
		exporter, err := otlptracehttp.New(ctx)
		if err != nil {
			_ = mp.Shutdown(ctx)
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(exporter))
	} else {
		slog.Info("trace export disabled; set OTEL_EXPORTER_OTLP_ENDPOINT to enable")
	}
	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.Error("telemetry export failed", "err", err) }))
	return func(ctx context.Context) error { return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx)) }, nil
}

// newTodoService supplies the service logger at the composition root.
func newTodoService(uc *biz.Usecase, logger *slog.Logger) *service.TodoService {
	return service.NewTodoService(uc, logger)
}
