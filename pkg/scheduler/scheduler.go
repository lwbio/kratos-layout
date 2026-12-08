// Package scheduler runs fixed-interval, idempotent jobs coordinated through Redis.
// Coordination is best effort: expired leases and Redis failover can cause duplicate
// execution. Handlers must honor context cancellation and tolerate repeated calls.
package scheduler

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type Task struct {
	Name     string
	Interval time.Duration
	Timeout  time.Duration
	Run      func(context.Context) error
}

type Scheduler struct {
	client *redis.Client
	prefix string
	logger *slog.Logger
	tasks  []Task
}

const (
	lease     = 30 * time.Second
	poll      = 5 * time.Second
	retention = 7 * 24 * time.Hour
)

// New validates registrations before starting any goroutines. Prefix must be shared
// by replicas of one deployment and distinct between environments.
func New(client *redis.Client, prefix string, logger *slog.Logger, tasks ...Task) (*Scheduler, error) {
	if client == nil || prefix == "" {
		return nil, fmt.Errorf("scheduler requires Redis and a key prefix")
	}
	if logger == nil {
		logger = slog.Default()
	}
	names := make(map[string]bool)
	for _, task := range tasks {
		if task.Name == "" || names[task.Name] || task.Interval < time.Second || task.Interval > retention || task.Timeout <= 0 || task.Run == nil {
			return nil, fmt.Errorf("invalid or duplicate scheduled task %q", task.Name)
		}
		names[task.Name] = true
	}
	return &Scheduler{client: client, prefix: prefix, logger: logger, tasks: append([]Task(nil), tasks...)}, nil
}

// Run waits for all handlers and lease renewals before returning.
func (s *Scheduler) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, task := range s.tasks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.loop(ctx, task)
		}()
	}
	wg.Wait()
}

func (s *Scheduler) loop(ctx context.Context, task Task) {
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := s.attempt(ctx, task); err != nil && ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "scheduled task failed", "task", task.Name, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// A task-wide lease prevents overlap. A separate batch record prevents execution
// after success and bounds retries to three attempts, including crashed owners.
// Redis TIME determines batches so replica clocks do not affect deduplication.
var claim = redis.NewScript(`
local now = redis.call('TIME')
local ms = now[1] * 1000 + math.floor(now[2] / 1000)
local batch = tostring(math.floor(ms / tonumber(ARGV[1])))
local record = KEYS[2] .. batch
local owner = batch .. ':' .. ARGV[2]
local held = redis.call('GET', KEYS[1])
if held then
  if string.sub(held, 1, string.len(batch) + 1) ~= batch .. ':' then
    redis.call('HSET', record, 'done', 1)
    redis.call('PEXPIRE', record, ARGV[4])
  end
  return ''
end
if redis.call('HGET', record, 'done') then return '' end
local attempts = tonumber(redis.call('HGET', record, 'attempts') or '0')
local next = tonumber(redis.call('HGET', record, 'next') or '0')
if attempts >= 3 or ms < next then return '' end
redis.call('HINCRBY', record, 'attempts', 1)
redis.call('PEXPIRE', record, ARGV[4])
redis.call('SET', KEYS[1], owner, 'PX', ARGV[3])
return batch
`)

var renew = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
`)

var finish = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == '1' then
  redis.call('HSET', KEYS[2], 'done', 1)
else
  local now = redis.call('TIME')
  local attempts = tonumber(redis.call('HGET', KEYS[2], 'attempts') or '1')
  redis.call('HSET', KEYS[2], 'next', now[1]*1000 + math.floor(now[2]/1000) + 5000*attempts)
end
redis.call('DEL', KEYS[1])
return 1
`)

func (s *Scheduler) attempt(ctx context.Context, task Task) error {
	// Hash tag keeps each task's lease and batch records in one Redis cluster slot.
	key := fmt.Sprintf("%s:{%x}", s.prefix, sha256.Sum256([]byte(task.Name)))
	token := uuid.NewString()
	opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	batch, err := claim.Run(opCtx, s.client, []string{key + ":lock", key + ":batch:"},
		task.Interval.Milliseconds(), token, lease.Milliseconds(), (2 * retention).Milliseconds()).Text()
	cancel()
	if err != nil || batch == "" {
		return err
	}
	owner := batch + ":" + token
	taskCtx, stop := context.WithTimeout(ctx, task.Timeout)
	renewed := make(chan error, 1)
	go func() { renewed <- s.keepLease(taskCtx, stop, key+":lock", owner) }()
	err = invoke(taskCtx, task.Run)
	if err == nil {
		err = taskCtx.Err()
	}
	stop()
	renewErr := <-renewed
	if renewErr != nil {
		return renewErr
	}
	success := "0"
	if err == nil {
		success = "1"
	}
	// Cancellation must not prevent releasing a lease, but release remains bounded.
	opCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	ok, finishErr := finish.Run(opCtx, s.client, []string{key + ":lock", key + ":batch:" + batch}, owner, success).Int()
	if finishErr != nil {
		return finishErr
	}
	if ok != 1 {
		return fmt.Errorf("task %s lost lease before completion", task.Name)
	}
	return err
}

func (s *Scheduler) keepLease(ctx context.Context, cancel context.CancelFunc, key, owner string) error {
	ticker := time.NewTicker(lease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			opCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			ok, err := renew.Run(opCtx, s.client, []string{key}, owner, lease.Milliseconds()).Int()
			stop()
			if ctx.Err() != nil {
				return nil
			}
			if err != nil || ok != 1 {
				cancel()
				return fmt.Errorf("lease renewal failed: result=%d error=%v", ok, err)
			}
		}
	}
}

func invoke(ctx context.Context, run func(context.Context) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("task panic: %v", value)
		}
	}()
	return run(ctx)
}
