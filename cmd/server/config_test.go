package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	v1 "github.com/go-kratos/kratos-layout/api/todo/v1"
	"github.com/google/uuid"
	"github.com/lwbio/kit/project"
	"github.com/lwbio/kit/scheduler"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kratos/kratos-layout/internal/conf"
)

func TestMCPConfigEnvironment(t *testing.T) {
	for _, enabled := range []string{"true", "false"} {
		t.Run(enabled, func(t *testing.T) {
			t.Setenv("KRATOS_MCP_ENABLED", enabled)
			t.Setenv("KRATOS_MCP_GRPC_TARGET", "127.0.0.1:19000")
			c := newConfig("../../configs")
			defer c.Close()
			if err := c.Load(); err != nil {
				t.Fatal(err)
			}
			var cfg conf.Bootstrap
			if err := c.Scan(&cfg); err != nil {
				t.Fatal(err)
			}
			if cfg.GetServer().GetMcp().GetEnabled() != (enabled == "true") || cfg.GetServer().GetMcp().GetGrpcTarget() != "127.0.0.1:19000" {
				t.Fatalf("MCP overrides not resolved: %v", cfg.GetServer().GetMcp())
			}
		})
	}
}

func TestTelemetryExport(t *testing.T) {
	oldTP, oldMP, oldProp := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	oldReg, oldGatherer := prometheus.DefaultRegisterer, prometheus.DefaultGatherer
	registry := prometheus.NewRegistry()
	prometheus.DefaultRegisterer, prometheus.DefaultGatherer = registry, registry
	defer func() {
		otel.SetTracerProvider(oldTP)
		otel.SetMeterProvider(oldMP)
		otel.SetTextMapPropagator(oldProp)
		prometheus.DefaultRegisterer, prometheus.DefaultGatherer = oldReg, oldGatherer
	}()
	var exported atomic.Bool
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/traces" && len(body) > 0 {
			exported.Store(true)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	shutdown, err := initTelemetry(context.Background(), project.NewIdentity(Name))
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := otel.Tracer("test").Start(context.Background(), "export-test")
	if !span.IsRecording() {
		t.Fatal("tracer is not recording")
	}
	counter, err := otel.Meter("test").Int64Counter("test.requests")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(ctx, 1)
	span.End()
	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "test_requests_total") {
		t.Fatalf("missing metric: %s", rec.Body.String())
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !exported.Load() {
		t.Fatal("no OTLP spans exported on shutdown")
	}
}

func TestApplicationJoinsMaintenance(t *testing.T) {
	for _, appErr := range []error{nil, errors.New("startup failed")} {
		started, finished := make(chan struct{}), make(chan struct{})
		err := run(func() error {
			<-started
			return appErr
		}, func(ctx context.Context) {
			close(started)
			<-ctx.Done()
			time.Sleep(10 * time.Millisecond)
			close(finished)
		})
		if !errors.Is(err, appErr) {
			t.Fatalf("run: %v", err)
		}
		select {
		case <-finished:
		default:
			t.Fatal("run returned before task exited")
		}
	}
}

func TestScheduledTasksCoordination(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	prefix := "scheduler-test:" + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	defer func() {
		keys, _ := client.Keys(context.Background(), prefix+"*").Result()
		if len(keys) > 0 {
			client.Del(context.Background(), keys...)
		}
	}()
	var successes, retries atomic.Int32
	tasks := []scheduler.Task{
		{Name: "success", Interval: time.Hour, Timeout: time.Second, Run: func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				return errors.New("missing timeout")
			}
			successes.Add(1)
			return nil
		}},
		{Name: "retry", Interval: time.Hour, Timeout: time.Second, Run: func(context.Context) error {
			retries.Add(1)
			return errors.New("retry")
		}},
	}
	var group sync.WaitGroup
	for i := 0; i < 2; i++ {
		jobs, err := scheduler.New(client, prefix, nil, tasks...)
		if err != nil {
			t.Fatal(err)
		}
		group.Add(1)
		go func() { defer group.Done(); jobs.Run(ctx) }()
	}
	group.Wait()
	if successes.Load() != 1 || retries.Load() != 3 {
		t.Fatalf("two replicas: success=%d retry=%d", successes.Load(), retries.Load())
	}
}

func TestScheduledTaskLeaseOwnership(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	prefix := "scheduler-test:" + uuid.NewString()
	key := fmt.Sprintf("%s:{%x}:lock", prefix, sha256.Sum256([]byte("owner")))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	jobs, err := scheduler.New(client, prefix, nil, scheduler.Task{
		Name: "owner", Interval: time.Hour, Timeout: time.Minute, Run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { jobs.Run(ctx); close(done) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("task never started")
	}
	// Replace ownership to emulate expiry and another worker's acquisition.
	if err := client.Set(context.Background(), key, "replacement", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("scheduler did not join handler")
	}
	if got := client.Get(context.Background(), key).Val(); got != "replacement" {
		t.Fatalf("old owner removed new lease: %q", got)
	}
	keys, _ := client.Keys(context.Background(), prefix+"*").Result()
	if len(keys) > 0 {
		client.Del(context.Background(), keys...)
	}
}

func TestScheduledTaskLeaseRenewalAndLoss(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	prefix := "scheduler-test:" + uuid.NewString()
	key := fmt.Sprintf("%s:{%x}:lock", prefix, sha256.Sum256([]byte("renew")))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, finished := make(chan struct{}), make(chan struct{})
	jobs, err := scheduler.New(client, prefix, nil, scheduler.Task{
		Name: "renew", Interval: time.Hour, Timeout: time.Minute, Run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(finished)
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { jobs.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
		keys, _ := client.Keys(context.Background(), prefix+"*").Result()
		if len(keys) > 0 {
			client.Del(context.Background(), keys...)
		}
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("task never started")
	}
	// Shorten the lease: the first renewal must extend it past this deadline.
	if err := client.PExpire(ctx, key, 15*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(11 * time.Second)
	if ttl := client.PTTL(ctx, key).Val(); ttl < 20*time.Second {
		t.Fatalf("lease was not renewed: %s", ttl)
	}
	if err := client.Set(ctx, key, "replacement", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	case <-time.After(12 * time.Second):
		t.Fatal("lost lease did not cancel handler")
	}
	if got := client.Get(ctx, key).Val(); got != "replacement" {
		t.Fatalf("replacement lease changed: %q", got)
	}
}

func TestScheduledTaskTakeoverAndOverlap(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR for a disposable Redis instance")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	for _, overlap := range []bool{false, true} {
		t.Run(fmt.Sprint(overlap), func(t *testing.T) {
			prefix := "scheduler-test:" + uuid.NewString()
			key := fmt.Sprintf("%s:{%x}", prefix, sha256.Sum256([]byte("recovery")))
			ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			defer cancel()
			defer func() {
				keys, _ := client.Keys(context.Background(), prefix+"*").Result()
				if len(keys) > 0 {
					client.Del(context.Background(), keys...)
				}
			}()
			now, err := client.Time(ctx).Result()
			if err != nil {
				t.Fatal(err)
			}
			batch := now.UnixMilli() / time.Hour.Milliseconds()
			ownerBatch := batch
			if overlap {
				ownerBatch--
			}
			if err := client.Set(ctx, key+":lock", fmt.Sprintf("%d:crashed", ownerBatch), 100*time.Millisecond).Err(); err != nil {
				t.Fatal(err)
			}
			if !overlap {
				if err := client.HSet(ctx, fmt.Sprintf("%s:batch:%d", key, batch), "attempts", 1).Err(); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			jobs, err := scheduler.New(client, prefix, nil, scheduler.Task{
				Name: "recovery", Interval: time.Hour, Timeout: time.Second, Run: func(context.Context) error {
					calls++
					cancel()
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			jobs.Run(ctx)
			want := 1
			if overlap {
				want = 0
			}
			if calls != want {
				t.Fatalf("executions=%d want=%d", calls, want)
			}
		})
	}
}

func testProjectName(value string) *v1.ProjectName {
	name, err := v1.ParseProjectName(value)
	if err != nil {
		panic(err)
	}
	return name
}

func TestStorageConfigEnvironment(t *testing.T) {
	t.Setenv("KRATOS_STORAGE_ADDR", "storage.example.test:443")
	t.Setenv("KRATOS_STORAGE_PARENT", "projects/example")
	t.Setenv("KRATOS_STORAGE_INSECURE", "false")
	c := newConfig("../../configs")
	defer c.Close()
	if err := c.Load(); err != nil {
		t.Fatal(err)
	}
	var cfg conf.Bootstrap
	if err := c.Scan(&cfg); err != nil {
		t.Fatal(err)
	}
	storage := cfg.GetService().GetStorage()
	if storage.GetAddr() != "storage.example.test:443" || storage.GetParent() != "projects/example" || storage.GetInsecure() {
		t.Fatalf("storage configuration: %v", storage)
	}
	if storage.GetTimeout().AsDuration() != 5*time.Second || storage.GetTransferTimeout().AsDuration() != 10*time.Minute {
		t.Fatalf("storage timeouts: %v", storage)
	}
}
