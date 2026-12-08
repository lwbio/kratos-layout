package idem

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"reflect"
	"time"

	"github.com/go-kratos/kratos/v3/log"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ExecTx adds optional idempotency to the owner's transaction runner and
// context-bound connection. It never creates a client or schema. The runner must
// reject nesting and finish commit before returning; fn must use its context.
func ExecTx(ctx context.Context, run func(context.Context, func(context.Context) error) error, connection func(context.Context) *gorm.DB, fn func(context.Context) error, opts ...TxOption) (err error) {
	callback := fn
	fn = func(ctx context.Context) error {
		err := callback(ctx)
		if stderrors.Is(err, ErrIdempotencyReplayed) {
			return ErrUnavailable
		}
		return err
	}
	var options TxOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.Request == (Request{}) {
		return run(ctx, fn)
	}
	request := options.Request
	defer observeSQLRequest(ctx, request, &err)
	if request.ID == "" || request.Operation == "" || request.Fingerprint == "" {
		return ErrInvalidArgument
	}
	var replayTarget any
	if options.Result != nil {
		value := reflect.ValueOf(options.Result)
		if value.Kind() != reflect.Pointer || value.IsNil() {
			return ErrInvalidArgument
		}
		replayTarget = reflect.New(value.Elem().Type()).Interface()
	}
	records := requestRepo{connection: connection}
	var replay bool
	err = run(ctx, func(ctx context.Context) error {
		var err error
		replay, err = records.Check(ctx, request, replayTarget)
		if err != nil || replay {
			return err
		}
		if err := fn(ctx); err != nil {
			return err
		}
		return records.Save(ctx, request, options.Result)
	})
	if err != nil {
		return err
	}
	if replay {
		if options.Result != nil {
			reflect.ValueOf(options.Result).Elem().Set(reflect.ValueOf(replayTarget).Elem())
		}
		return ErrIdempotencyReplayed
	}
	return nil
}

const mutationRetention = 24 * time.Hour

// mutationRecord is committed together with the resource, never as a pending lease.
type mutationRecord struct {
	ID          uint64    `gorm:"primaryKey;autoIncrement"`
	Operation   string    `gorm:"type:varchar(255);not null"`
	RequestID   string    `gorm:"type:char(36);not null;uniqueIndex:mutation_request_id"`
	Fingerprint string    `gorm:"type:char(64);not null"`
	Result      []byte    `gorm:"type:longblob"`
	CreatedAt   time.Time `gorm:"not null;precision:6"`
	ExpiresAt   time.Time `gorm:"not null;precision:6;index:mutation_expiry"`
}

func (mutationRecord) TableName() string { return "todo_mutations" }

type requestRepo struct {
	connection func(context.Context) *gorm.DB
}

// Migrate explicitly prepares optional SQL idempotency storage.
// Run during deployment before enabling any WithIdempotency calls.
func Migrate(ctx context.Context, db *gorm.DB) error {
	return sqlError(ctx, db.WithContext(ctx).AutoMigrate(&mutationRecord{}))
}

// Check reserves and locks a request until its enclosing transaction completes.
func (r *requestRepo) Check(ctx context.Context, request Request, result any) (bool, error) {
	if !inTransaction(r.connection(ctx)) || request.ID == "" || request.Operation == "" || request.Fingerprint == "" {
		return false, ErrUnavailable
	}
	tx := r.connection(ctx)
	now := time.Now().UTC()
	row := mutationRecord{Operation: request.Operation, RequestID: request.ID, Fingerprint: request.Fingerprint, CreatedAt: now, ExpiresAt: now.Add(mutationRetention)}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
		return false, sqlError(ctx, err)
	}
	row = mutationRecord{}
	if err := tx.Where("request_id = ?", request.ID).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&row).Error; err != nil {
		return false, sqlError(ctx, err)
	}
	if !row.ExpiresAt.After(time.Now().UTC()) {
		// Replace expired identity while holding the row lock.
		if err := tx.Model(&row).Updates(map[string]any{"operation": request.Operation, "fingerprint": request.Fingerprint, "result": nil, "created_at": now, "expires_at": now.Add(mutationRetention)}).Error; err != nil {
			return false, sqlError(ctx, err)
		}
		return false, nil
	}
	if row.Operation != request.Operation || row.Fingerprint != request.Fingerprint {
		return false, ErrConflict
	}
	if len(row.Result) == 0 {
		return false, nil
	}
	var saved requestResult
	if err := json.Unmarshal(row.Result, &saved); err != nil {
		return false, sqlError(ctx, err)
	}
	if saved.Version != 1 {
		return false, ErrUnavailable
	}
	if result != nil {
		if len(saved.Value) == 0 || string(saved.Value) == "null" {
			return false, ErrUnavailable
		}
		if err := json.Unmarshal(saved.Value, result); err != nil {
			return false, sqlError(ctx, err)
		}
	}
	return true, nil
}

// requestResult distinguishes a committed success without a body from a reservation.
type requestResult struct {
	Version int             `json:"version"`
	Value   json.RawMessage `json:"value,omitempty"`
}

func (r *requestRepo) Save(ctx context.Context, request Request, result any) error {
	if !inTransaction(r.connection(ctx)) || request.ID == "" || request.Operation == "" || request.Fingerprint == "" {
		return ErrUnavailable
	}
	saved := requestResult{Version: 1}
	if result != nil {
		value, err := json.Marshal(result)
		if err != nil {
			return sqlError(ctx, err)
		}
		if string(value) == "null" {
			return ErrUnavailable
		}
		saved.Value = value
	}
	encoded, err := json.Marshal(saved)
	if err != nil {
		return sqlError(ctx, err)
	}
	now := time.Now().UTC()
	updated := r.connection(ctx).Model(&mutationRecord{}).
		Where("request_id = ? AND operation = ? AND fingerprint = ? AND (result IS NULL OR LENGTH(result) = 0)", request.ID, request.Operation, request.Fingerprint).
		Updates(map[string]any{"result": encoded, "created_at": now, "expires_at": now.Add(mutationRetention)})
	if updated.Error != nil {
		return sqlError(ctx, updated.Error)
	}
	if updated.RowsAffected != 1 {
		return ErrUnavailable
	}
	return nil
}

// Recheck expiry when deleting: a selected key may have been reused meanwhile.
func cleanExpired(ctx context.Context, db *gorm.DB, cutoff time.Time) error {
	for {
		var ids []uint64
		if err := db.WithContext(ctx).Model(&mutationRecord{}).Where("expires_at <= ?", cutoff).Order("id").Limit(500).Pluck("id", &ids).Error; err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		deleted := db.WithContext(ctx).Where("id IN ? AND expires_at <= ?", ids, cutoff).Delete(&mutationRecord{})
		if deleted.Error != nil {
			return deleted.Error
		}
		count, _ := otel.Meter("github.com/go-kratos/kratos-layout/pkg/idem").Int64Counter("mutation.cleanup.deleted")
		count.Add(ctx, deleted.RowsAffected)
	}
}

// CleanExpired removes records expired at cutoff. Callers own scheduling.
func CleanExpired(ctx context.Context, db *gorm.DB, cutoff time.Time) error {
	ctx, span := otel.Tracer("github.com/go-kratos/kratos-layout/pkg/idem").Start(ctx, "mutation.cleanup")
	start := time.Now()
	err := cleanExpired(ctx, db, cutoff)
	outcome := "success"
	if err != nil {
		outcome = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, "cleanup failed")
	}
	duration, _ := otel.Meter("github.com/go-kratos/kratos-layout/pkg/idem").Float64Histogram("mutation.cleanup.duration", metric.WithUnit("s"))
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("outcome", outcome)))
	if err == nil {
		lastSuccess, _ := otel.Meter("github.com/go-kratos/kratos-layout/pkg/idem").Int64Gauge("mutation.cleanup.last_success", metric.WithUnit("s"))
		lastSuccess.Record(ctx, time.Now().Unix())
		log.InfoContext(ctx, "mutation cleanup finished", "duration", time.Since(start))
	} else {
		log.ErrorContext(ctx, "mutation cleanup failed", "duration", time.Since(start), "err", err)
	}
	span.End()
	return sqlError(ctx, err)
}

func inTransaction(db *gorm.DB) bool {
	_, ok := db.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

func sqlError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log.ErrorContext(ctx, "SQL idempotency storage failed", "err", err)
	return ErrUnavailable
}

func observeSQLRequest(ctx context.Context, request Request, err *error) {
	outcome := "executed"
	switch {
	case stderrors.Is(*err, ErrIdempotencyReplayed):
		outcome = "replay"
	case stderrors.Is(*err, ErrConflict):
		outcome = "conflict"
	case *err != nil:
		outcome = "error"
	}
	count, _ := otel.Meter("github.com/go-kratos/kratos-layout/pkg/idem").Int64Counter("mutation.requests")
	count.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", request.Operation), attribute.String("outcome", outcome)))
}
