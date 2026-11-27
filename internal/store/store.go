// Package store persists Fray jobs and their effects in PostgreSQL.
//
// Every state change is either a single statement or a single short
// transaction, and all timestamps come from the database clock (now()),
// so a crash at any point leaves the database in a recoverable state.
package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// migrateLockID is an arbitrary key for the advisory lock that serializes
// concurrent Migrate calls (for example, the API and worker starting at once).
const migrateLockID = 7316001

// Status is the lifecycle state of a job.
type Status string

const (
	StatusQueued     Status = "queued"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
)

var (
	// ErrNotFound means no job has the requested ID.
	ErrNotFound = errors.New("job not found")
	// ErrIdempotencyConflict means the idempotency key is already used by a
	// job with a different payload.
	ErrIdempotencyConflict = errors.New("idempotency key already used with a different payload")
	// ErrNoJobAvailable means no job is currently claimable.
	ErrNoJobAvailable = errors.New("no job available")
	// ErrLeaseLost means the worker no longer holds a valid lease on the job:
	// the lease expired, or another worker reclaimed the job.
	ErrLeaseLost = errors.New("lease lost")
	// ErrInvalidInput means PostgreSQL rejected a submitted value that is
	// valid JSON but cannot be stored, such as \u0000 in a string, a lone
	// UTF-16 surrogate, an out-of-range number, or excessive nesting.
	ErrInvalidInput = errors.New("input cannot be stored")
)

// inputRejectionCodes are the SQLSTATE codes PostgreSQL returns when a
// submitted key or payload value cannot be stored. Each was observed for the
// input listed. Any other database error is treated as an internal failure.
var inputRejectionCodes = map[string]bool{
	"22021": true, // character_not_in_repertoire: NUL byte in a text value
	"22P05": true, // untranslatable_character: \u0000 in a JSON string
	"22P02": true, // invalid_text_representation: lone surrogate in a JSON string
	"22003": true, // numeric_value_out_of_range: number beyond numeric's range
	"54001": true, // statement_too_complex: nesting beyond the stack depth limit
}

func isInputRejection(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && inputRejectionCodes[pgErr.Code]
}

// Job is a row of the jobs table.
type Job struct {
	ID             int64           `json:"id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	AttemptCount   int             `json:"attempt_count"`
	LeasedBy       *string         `json:"leased_by"`
	LeaseUntil     *time.Time      `json:"lease_until"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// Claim is a worker's lease on one job. Attempt is the job's attempt_count at
// claim time and acts as a fencing token: once another worker reclaims the
// job, the attempt count moves on and this claim can no longer complete it.
type Claim struct {
	JobID    int64
	WorkerID string
	Attempt  int
	Payload  json.RawMessage
}

const (
	// DefaultCompletionTimeout is the default server-enforced limit on a
	// completion transaction. See WithCompletionTimeout.
	DefaultCompletionTimeout = 5 * time.Second

	// MaxCompletionTimeout is the largest completion timeout PostgreSQL
	// accepts: transaction_timeout is an integer number of milliseconds, at
	// most 2147483647 (about 24.8 days). Larger values are rejected by the
	// server, which would make every completion fail.
	MaxCompletionTimeout = math.MaxInt32 * time.Millisecond
)

// Store provides job operations on a PostgreSQL connection pool.
type Store struct {
	pool              *pgxpool.Pool
	completionTimeout time.Duration

	// afterLock, if set, runs inside CompleteJob right after the row lock is
	// taken. Tests use it to simulate a worker that stalls mid-transaction.
	afterLock func()
}

// New returns a Store that uses pool, with DefaultCompletionTimeout.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, completionTimeout: DefaultCompletionTimeout}
}

// WithCompletionTimeout returns a copy of s whose completion transactions
// are limited to d by PostgreSQL itself (transaction_timeout, set locally to
// that transaction only). If a worker stalls while holding the job's row
// lock, the server terminates its session after d, releasing the lock, so
// the job can be reclaimed once its lease has expired. d is sent to
// PostgreSQL in whole milliseconds; that value must be between 1 and
// 2147483647 (MaxCompletionTimeout). It should also be well below the lease
// duration.
func (s *Store) WithCompletionTimeout(d time.Duration) (*Store, error) {
	// Validate exactly the value CompleteJob will send.
	switch ms := d.Milliseconds(); {
	case ms < 1:
		return nil, fmt.Errorf("completion timeout must be at least 1ms, got %v", d)
	case ms > math.MaxInt32:
		return nil, fmt.Errorf("completion timeout must be at most %dms (PostgreSQL's transaction_timeout limit), got %dms",
			int64(math.MaxInt32), ms)
	}
	c := *s
	c.completionTimeout = d
	return &c, nil
}

// Open creates a connection pool and verifies that the database is reachable.
func Open(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	return OpenConfig(ctx, cfg)
}

// OpenConfig is Open with a parsed pool configuration, for callers that set
// pool hooks such as AfterConnect. The ping opens a first connection, so a
// failing AfterConnect makes OpenConfig fail.
func OpenConfig(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

// Migrate creates the schema if it does not already exist.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrateLockID); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	if _, err := tx.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("apply schema: %w", err)
	}
	return tx.Commit(ctx)
}

const jobColumns = `id, idempotency_key, payload, status, attempt_count,
	leased_by, lease_until, created_at, updated_at`

func scanJob(row pgx.Row, extra ...any) (Job, error) {
	var j Job
	var payload []byte
	dest := append([]any{
		&j.ID, &j.IdempotencyKey, &payload, &j.Status, &j.AttemptCount,
		&j.LeasedBy, &j.LeaseUntil, &j.CreatedAt, &j.UpdatedAt,
	}, extra...)
	if err := row.Scan(dest...); err != nil {
		return Job{}, err
	}
	j.Payload = payload
	return j, nil
}

// CreateJob stores a new queued job. It is idempotent on key:
//
//   - new key: the job is inserted and created is true.
//   - existing key with an equivalent payload: the existing job is returned
//     and created is false. Payloads are compared as JSONB, so key order and
//     whitespace do not matter.
//   - existing key with a different payload: ErrIdempotencyConflict, along
//     with the existing job.
//   - a value PostgreSQL cannot store: ErrInvalidInput.
//
// The unique constraint on idempotency_key makes this safe under concurrent
// requests: if another request inserts the same key first, ON CONFLICT waits
// for it to commit and then skips the insert. The follow-up SELECT is a new
// statement, so under READ COMMITTED it sees that committed row.
//
// The job is committed before CreateJob returns.
func (s *Store) CreateJob(ctx context.Context, key string, payload json.RawMessage) (job Job, created bool, err error) {
	job, err = scanJob(s.pool.QueryRow(ctx, `
		INSERT INTO jobs (idempotency_key, payload)
		VALUES ($1, $2::jsonb)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+jobColumns,
		key, string(payload)))
	if err == nil {
		return job, true, nil
	}
	if isInputRejection(err) {
		return Job{}, false, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, fmt.Errorf("insert job: %w", err)
	}

	var samePayload bool
	job, err = scanJob(s.pool.QueryRow(ctx, `
		SELECT `+jobColumns+`, payload = $2::jsonb
		FROM jobs
		WHERE idempotency_key = $1`,
		key, string(payload)), &samePayload)
	if err != nil {
		// Jobs are never deleted, so the conflicting row must exist.
		return Job{}, false, fmt.Errorf("load existing job for idempotency key: %w", err)
	}
	if !samePayload {
		return job, false, ErrIdempotencyConflict
	}
	return job, false, nil
}

// GetJob returns the job with the given ID, or ErrNotFound.
func (s *Store) GetJob(ctx context.Context, id int64) (Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

// ClaimJob leases the oldest claimable job to workerID for leaseDuration.
// A job is claimable if it is queued, or if it is processing but its lease
// has expired (its worker crashed or stalled). The claim increments
// attempt_count and commits immediately.
//
// FOR UPDATE SKIP LOCKED lets concurrent workers claim different jobs
// without blocking on, or double-claiming, the same row. Because the claim
// never waits for a lock and runs as its own transaction, now() here is the
// time the statement started.
//
// It returns ErrNoJobAvailable if nothing is claimable.
func (s *Store) ClaimJob(ctx context.Context, workerID string, leaseDuration time.Duration) (Claim, error) {
	c := Claim{WorkerID: workerID}
	var payload []byte
	err := s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status        = 'processing',
		    attempt_count = attempt_count + 1,
		    leased_by     = $1,
		    lease_until   = now() + $2 * interval '1 millisecond',
		    updated_at    = now()
		WHERE id = (
			SELECT id FROM jobs
			WHERE status = 'queued'
			   OR (status = 'processing' AND lease_until < now())
			ORDER BY id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		RETURNING id, attempt_count, payload`,
		workerID, leaseDuration.Milliseconds()).Scan(&c.JobID, &c.Attempt, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return Claim{}, ErrNoJobAvailable
	}
	if err != nil {
		return Claim{}, fmt.Errorf("claim job: %w", err)
	}
	c.Payload = payload
	return c, nil
}

// CompleteJob records the job's effect and marks it completed, atomically in
// one transaction. It succeeds only if c still holds the job's lease: same
// worker, same attempt, and the lease has not expired. Otherwise it returns
// ErrLeaseLost and records nothing.
//
// Lease cutoff: the lease is valid if lease_until is later than the database
// clock (clock_timestamp()) at the moment the check runs, which is after this
// transaction holds the job's row lock. now() is not used because it is
// fixed at transaction start and would accept a lease that expired while the
// transaction waited for the lock. Once the check passes, the job cannot be
// reclaimed before commit: the claim query skips locked rows.
//
// The row lock is taken first, before the effect INSERT, which also
// serializes workers racing to complete the same job.
//
// Stalled workers: because the claim query skips locked rows, a worker that
// hangs while holding the lock would block recovery of the job forever, even
// after its lease expired. The transaction is therefore limited by
// PostgreSQL's transaction_timeout (see WithCompletionTimeout). When it
// fires, the server ends the session and rolls the transaction back, so
// nothing is recorded and the lock is released.
func (s *Store) CompleteJob(ctx context.Context, c Claim, result string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin completion: %w", err)
	}
	defer tx.Rollback(ctx)

	// Applies to this transaction only (is_local = true); it reverts at commit
	// or rollback, so the pooled connection is left unchanged.
	if _, err := tx.Exec(ctx, `SELECT set_config('transaction_timeout', $1, true)`,
		fmt.Sprintf("%dms", s.completionTimeout.Milliseconds())); err != nil {
		return fmt.Errorf("set completion timeout: %w", err)
	}

	// Take the row lock in its own statement, so that the lease check below
	// is evaluated only after any wait for the lock has finished.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, c.JobID); err != nil {
		return fmt.Errorf("lock job: %w", err)
	}
	if s.afterLock != nil {
		s.afterLock()
	}

	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status      = 'completed',
		    leased_by   = NULL,
		    lease_until = NULL,
		    updated_at  = clock_timestamp()
		WHERE id = $1
		  AND status = 'processing'
		  AND attempt_count = $2
		  AND leased_by = $3
		  AND lease_until > clock_timestamp()`,
		c.JobID, c.Attempt, c.WorkerID)
	if err != nil {
		return fmt.Errorf("mark job completed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO job_effects (job_id, result) VALUES ($1, $2)`,
		c.JobID, result); err != nil {
		return fmt.Errorf("record job effect: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit completion: %w", err)
	}
	return nil
}
