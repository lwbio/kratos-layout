package idem

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

const requestRetention = 24 * time.Hour

type requestStore struct {
	rdb    *redis.Client
	prefix string
}

// WithPrefix uses the prefix verbatim; include a delimiter if desired.
func WithPrefix(prefix string) Option { return func(o *options) { o.prefix = prefix } }

// NewRequestStore borrows rdb; its caller owns the client's lifecycle.
func NewRequestStore(rdb *redis.Client, opts ...Option) Store {
	o := options{prefix: "idem:requests:"}
	for _, opt := range opts {
		opt(&o)
	}
	return &requestStore{rdb: rdb, prefix: o.prefix}
}

var claimRequest = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
 return {0, unpack(redis.call('HMGET', KEYS[1], 'state', 'operation', 'fingerprint', 'owner', 'response'))}
end
redis.call('HSET', KEYS[1], 'state', 'PROCESSING', 'operation', ARGV[1], 'fingerprint', ARGV[2], 'owner', ARGV[3], 'response', '')
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return {1}
`)
var finishRequest = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] or redis.call('HGET', KEYS[1], 'state') ~= 'PROCESSING' then return 0 end
redis.call('HSET', KEYS[1], 'state', ARGV[2], 'response', ARGV[3])
if ARGV[2] == 'SUCCEEDED' then redis.call('PEXPIRE', KEYS[1], ARGV[4]) end
return 1
`)

func (s *requestStore) Claim(ctx context.Context, r *Record) (*Record, bool, error) {
	if s.rdb == nil {
		return nil, false, fmt.Errorf("idem: storage unavailable")
	}
	values, err := claimRequest.Run(ctx, s.rdb, []string{s.prefix + r.RequestID}, r.Operation, r.Fingerprint, r.Owner, requestRetention.Milliseconds()).Slice()
	if err != nil {
		return nil, false, s.failure(ctx, r.RequestID, err)
	}
	if len(values) == 1 && values[0] == int64(1) {
		return r, true, nil
	}
	if len(values) != 6 || values[0] != int64(0) {
		return nil, false, s.failure(ctx, r.RequestID, fmt.Errorf("invalid request record"))
	}
	fields := make([]string, 5)
	for i := range fields {
		value, ok := values[i+1].(string)
		if !ok {
			return nil, false, s.failure(ctx, r.RequestID, fmt.Errorf("incomplete request record"))
		}
		fields[i] = value
	}
	return &Record{RequestID: r.RequestID, State: fields[0], Operation: fields[1], Fingerprint: fields[2], Owner: fields[3], Response: []byte(fields[4])}, false, nil
}
func (s *requestStore) Finish(ctx context.Context, r *Record) error {
	if s.rdb == nil {
		return fmt.Errorf("idem: storage unavailable")
	}
	if r.State != "SUCCEEDED" && r.State != "UNKNOWN" {
		return fmt.Errorf("idem: invalid terminal state %q", r.State)
	}
	n, err := finishRequest.Run(ctx, s.rdb, []string{s.prefix + r.RequestID}, r.Owner, r.State, r.Response, requestRetention.Milliseconds()).Int()
	if err != nil {
		return s.failure(ctx, r.RequestID, err)
	}
	if n != 1 {
		return s.failure(ctx, r.RequestID, fmt.Errorf("request ownership lost or record expired"))
	}
	return nil
}
func (s *requestStore) failure(ctx context.Context, id string, err error) error {
	slog.ErrorContext(ctx, "idempotency storage failed", "request_id", id, "err", err)
	return fmt.Errorf("idem: storage failure: %w", err)
}
