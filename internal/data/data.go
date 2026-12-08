package data

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/go-kratos/kratos-layout/internal/biz"
	"github.com/go-kratos/kratos-layout/internal/conf"
	"github.com/go-kratos/kratos-layout/pkg/idem"
	"github.com/go-kratos/kratos-layout/pkg/pubsub"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/google/wire"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	gormtracing "gorm.io/plugin/opentelemetry/tracing"
)

var ProviderSet = wire.NewSet(NewStorage, NewData, NewTodoRepo, NewTodoEvents, NewPubRepo, NewTransaction)

// Data owns the long-lived database, Redis, and messaging clients.
type Data struct {
	db      *gorm.DB
	rdb     *redis.Client
	runtime *pubsub.Runtime
	mcp     *grpc.ClientConn
}

func NewData(c *conf.Data, sc *conf.Server) (*Data, func(), error) {
	dc := c.GetDatabase()
	if dc.GetDriver() != "mysql" {
		return nil, nil, fmt.Errorf("unsupported database driver %q", dc.GetDriver())
	}
	db, err := gorm.Open(mysql.Open(dc.GetSource()), &gorm.Config{TranslateError: true})
	if err != nil {
		return nil, nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, nil, err
	}
	if err := db.Use(gormtracing.NewPlugin(gormtracing.WithoutQueryVariables())); err != nil {
		sqlDB.Close()
		return nil, nil, err
	}
	if dc.GetDebug() {
		db = db.Debug()
	}
	if dc.GetAutoMigrate() {
		if err := db.Set("gorm:table_options", "CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin").AutoMigrate(&todoRecord{}); err != nil {
			sqlDB.Close()
			return nil, nil, err
		}
	}
	mc := c.GetMessaging()
	runtime, err := pubsub.New(pubsub.Config{URL: mc.GetUrl(), Namespace: mc.GetNamespace()})
	if err != nil {
		sqlDB.Close()
		return nil, nil, err
	}
	d := &Data{db: db, runtime: runtime}
	cleanup := func() {
		if d.rdb != nil {
			if err := d.rdb.Close(); err != nil {
				log.Error("closing Redis", "err", err)
			}
		}
		if d.mcp != nil {
			if err := d.mcp.Close(); err != nil {
				log.Error("closing MCP gRPC connection", "err", err)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := runtime.Stop(ctx); err != nil {
			log.Error("closing messaging", "err", err)
		}

		if err := sqlDB.Close(); err != nil {
			log.Error("closing database", "err", err)
		}
	}
	d.rdb, err = newRedisClient(c.GetRedis())
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	d.mcp, err = newLocalConnection(sc)
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return d, cleanup, nil
}

// PubSubRuntime exposes the shared client to application wiring.
func (d *Data) PubSubRuntime() *pubsub.Runtime { return d.runtime }

// newLocalConnection is shared by MCP and Sync and dials lazily after startup.
func newLocalConnection(c *conf.Server) (*grpc.ClientConn, error) {
	target := strings.TrimSpace(c.GetMcp().GetGrpcTarget())
	if target == "" {
		if c.GetMcp().GetEnabled() {
			return nil, fmt.Errorf("server.mcp.grpc_target is required when MCP is enabled")
		}
		target = c.GetGrpc().GetAddr()
		if target == "" {
			target = "127.0.0.1:9000"
		}
		if host, port, err := net.SplitHostPort(target); err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
			target = net.JoinHostPort("127.0.0.1", port)
		}
	}
	return grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
}

// MCPConnection is consumed by server via a cmd-owned Wire interface binding.
func (d *Data) MCPConnection() grpc.ClientConnInterface {
	if d.mcp == nil {
		return nil
	}
	return d.mcp
}

// newRedisClient is lazy; repositories share Data.rdb rather than opening pools.
// Omit Redis or leave addr empty to disable it in applications that do not use it.
func newRedisClient(c *conf.Data_Redis) (*redis.Client, error) {
	if strings.TrimSpace(c.GetAddr()) == "" {
		return nil, nil
	}
	opts := &redis.Options{Addr: c.GetAddr(), Network: c.GetNetwork()}
	if strings.Contains(c.GetAddr(), "://") {
		parsed, err := redis.ParseURL(c.GetAddr())
		if err != nil {
			return nil, fmt.Errorf("invalid data.redis.addr URL")
		}
		opts = parsed
		if c.GetNetwork() != "" {
			opts.Network = c.GetNetwork()
		}
	}
	if opts.Network == "" {
		opts.Network = "tcp"
	}
	switch opts.Network {
	case "tcp", "tcp4", "tcp6":
		if _, _, err := net.SplitHostPort(opts.Addr); err != nil {
			return nil, fmt.Errorf("data.redis.addr must contain a host and port")
		}
	case "unix":
	default:
		return nil, fmt.Errorf("unsupported data.redis.network %q", opts.Network)
	}
	if timeout := c.GetReadTimeout(); timeout != nil {
		if timeout.CheckValid() != nil || timeout.AsDuration() <= 0 {
			return nil, fmt.Errorf("data.redis.read_timeout must be a positive duration")
		}
		opts.ReadTimeout = timeout.AsDuration()
	}
	if timeout := c.GetWriteTimeout(); timeout != nil {
		if timeout.CheckValid() != nil || timeout.AsDuration() <= 0 {
			return nil, fmt.Errorf("data.redis.write_timeout must be a positive duration")
		}
		opts.WriteTimeout = timeout.AsDuration()
	}
	opts.ContextTimeoutEnabled = true
	client := redis.NewClient(opts)
	if err := redisotel.InstrumentTracing(client, redisotel.WithDBStatement(false)); err != nil {
		client.Close()
		return nil, err
	}
	if err := redisotel.InstrumentMetrics(client); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

// Ready checks dependencies without leaking driver details through health endpoints.
func (d *Data) Ready(ctx context.Context) error {
	if d.db == nil {
		return fmt.Errorf("database unavailable")
	}
	db, err := d.db.DB()
	if err != nil {
		return fmt.Errorf("database unavailable")
	}
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("database unavailable")
	}
	if d.rdb != nil {
		if err := d.rdb.Ping(ctx).Err(); err != nil {
			return fmt.Errorf("redis unavailable")
		}
	}
	if d.runtime == nil || d.runtime.State() != pubsub.Ready {
		return fmt.Errorf("messaging unavailable")
	}
	return nil
}

// The context key includes the owner so a transaction cannot leak to another pool.
type transactionKey struct{ owner *Data }

func NewTransaction(d *Data) biz.Transaction { return d }

func (d *Data) transaction(ctx context.Context) *gorm.DB {
	tx, _ := ctx.Value(transactionKey{d}).(*gorm.DB)
	return tx
}

// DB selects the transaction connection for all repositories using this Data.
func (d *Data) DB(ctx context.Context) *gorm.DB {
	if tx := d.transaction(ctx); tx != nil {
		return tx.WithContext(ctx)
	}
	return d.db.WithContext(ctx)
}

func (d *Data) Cache() *redis.Client {
	return d.rdb
}

// ExecTx adapts the shared SQL transaction and its context to optional idempotency.
func (d *Data) ExecTx(ctx context.Context, fn func(context.Context) error, opts ...idem.TxOption) error {
	return idem.ExecTx(ctx, d.execTx, d.DB, fn, opts...)
}

func (d *Data) execTx(ctx context.Context, fn func(context.Context) error) error {
	if d.transaction(ctx) != nil {
		return biz.ErrTodoStorageFailure
	}
	var callbackErr error
	err := d.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		callbackErr = fn(context.WithValue(ctx, transactionKey{d}, tx))
		return callbackErr
	})
	if callbackErr != nil {
		return callbackErr
	}
	return storageError(ctx, err)
}
