// Package grpcclient constructs outbound gRPC connections with shared defaults.
package grpcclient

import (
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

type Config struct {
	Addr     string
	Insecure bool
}

// New dials lazily. Empty Addr returns a nil connection and a no-op cleanup.
// TLS uses system roots unless Insecure explicitly selects plaintext.
// Options may add service-specific limits or override transport defaults.
// The caller owns the returned connection and should register cleanup with Wire.
func New(cfg Config, opts ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		return nil, func() {}, nil
	}
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if cfg.Insecure {
		creds = insecure.NewCredentials()
	}
	defaults := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithDisableRetry(),
	}
	conn, err := grpc.NewClient(addr, append(defaults, opts...)...)
	if err != nil {
		return nil, nil, err
	}
	return conn, func() { _ = conn.Close() }, nil
}

// Timeout converts an optional protobuf duration, rejecting nonpositive values.
// Each adapter supplies defaults and applies deadlines to its own RPC lifecycle.
func Timeout(value *durationpb.Duration, fallback time.Duration) (time.Duration, error) {
	if value == nil {
		if fallback <= 0 {
			return 0, fmt.Errorf("timeout must be positive")
		}
		return fallback, nil
	}
	if err := value.CheckValid(); err != nil {
		return 0, err
	}
	if d := value.AsDuration(); d > 0 {
		return d, nil
	}
	return 0, fmt.Errorf("timeout must be positive")
}
