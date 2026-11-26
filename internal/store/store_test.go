package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
	"fray/internal/testdb"
)

// Lease long enough that it never expires on its own during a test, even on
// a slow machine. Expiry is simulated with testdb.ExpireLease instead.
const lease = 5 * time.Minute

var ctx = context.Background()

// newStore returns a Store backed by a fresh, isolated schema. Tests that use
// it run in parallel.
func newStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	t.Parallel()
	pool := testdb.New(t)
	return store.New(pool), pool
}

func mustCreate(t *testing.T, s *store.Store, key, payload string) store.Job {
	t.Helper()
	job, created, err := s.CreateJob(ctx, key, json.RawMessage(payload))
	if err != nil {
		t.Fatalf("CreateJob(%q): %v", key, err)
	}
	if !created {
		t.Fatalf("CreateJob(%q): created = false, want true", key)
	}
	return job
}

func mustClaim(t *testing.T, s *store.Store, workerID string) store.Claim {
	t.Helper()
	c, err := s.ClaimJob(ctx, workerID, lease)
	if err != nil {
		t.Fatalf("ClaimJob(%q): %v", workerID, err)
	}
	return c
}

func TestMigrateIsIdempotent(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t) // already migrated once
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
}

// The schema itself rejects jobs whose lease fields do not match their status,
// regardless of what the Go code does.
func TestSchemaRejectsInconsistentLeaseFields(t *testing.T) {
	_, pool := newStore(t)
	type row struct {
		status   string
		owner    *string
		deadline bool // whether lease_until is set
	}
	w1 := "w1"
	insert := func(key string, r row) error {
		_, err := pool.Exec(ctx, `
			INSERT INTO jobs (idempotency_key, status, leased_by, lease_until)
			VALUES ($1, $2, $3, CASE WHEN $4 THEN now() END)`,
			key, r.status, r.owner, r.deadline)
		return err
	}

	invalid := map[string]row{
		"queued with leased_by":       {"queued", &w1, false},
		"queued with lease_until":     {"queued", nil, true},
		"queued with both":            {"queued", &w1, true},
		"completed with leased_by":    {"completed", &w1, false},
		"completed with lease_until":  {"completed", nil, true},
		"processing without lease":    {"processing", nil, false},
		"processing without owner":    {"processing", nil, true},
		"processing without deadline": {"processing", &w1, false},
	}
	for name, r := range invalid {
		t.Run(name, func(t *testing.T) {
			err := insert(name, r)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.ConstraintName != "jobs_lease_matches_status" {
				t.Errorf("insert %+v: err = %v, want jobs_lease_matches_status violation", r, err)
			}
		})
	}

	valid := map[string]row{
		"queued":     {"queued", nil, false},
		"processing": {"processing", &w1, true},
		"completed":  {"completed", nil, false},
	}
	for name, r := range valid {
		if err := insert("valid "+name, r); err != nil {
			t.Errorf("valid %s row rejected: %v", name, err)
		}
	}
}

func TestCreateJobStoresQueuedJob(t *testing.T) {
	s, _ := newStore(t)

	job := mustCreate(t, s, "key-1", `{"n": 1}`)

	if job.ID == 0 || job.Status != store.StatusQueued || job.AttemptCount != 0 {
		t.Errorf("new job = %+v, want nonzero ID, queued, 0 attempts", job)
	}
	if job.LeasedBy != nil || job.LeaseUntil != nil {
		t.Errorf("new job has a lease: %+v", job)
	}

	got, err := s.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.IdempotencyKey != "key-1" || string(got.Payload) != `{"n": 1}` {
		t.Errorf("GetJob = key %q payload %s", got.IdempotencyKey, got.Payload)
	}
}

func TestCreateJobSameKeyEquivalentPayloadReturnsExisting(t *testing.T) {
	s, _ := newStore(t)
	first := mustCreate(t, s, "key-1", `{"a": 1, "b": 2}`)

	// Same JSON value with different key order and whitespace.
	again, created, err := s.CreateJob(ctx, "key-1", json.RawMessage(`{"b":2,"a":1}`))
	if err != nil {
		t.Fatalf("repeat CreateJob: %v", err)
	}
	if created {
		t.Error("repeat CreateJob: created = true, want false")
	}
	if again.ID != first.ID {
		t.Errorf("repeat CreateJob returned job %d, want %d", again.ID, first.ID)
	}
}

func TestCreateJobSameKeyDifferentPayloadConflicts(t *testing.T) {
	s, _ := newStore(t)
	first := mustCreate(t, s, "key-1", `{"n": 1}`)

	existing, created, err := s.CreateJob(ctx, "key-1", json.RawMessage(`{"n": 2}`))
	if !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("CreateJob with different payload: err = %v, want ErrIdempotencyConflict", err)
	}
	if created || existing.ID != first.ID {
		t.Errorf("conflict returned created=%v job %d, want false, %d", created, existing.ID, first.ID)
	}
}

// Many concurrent submissions of one key, with two different payloads:
// exactly one insert wins; requests matching the winner's payload get the
// existing job; the rest get a conflict. No request errors otherwise.
func TestCreateJobConcurrentSameKey(t *testing.T) {
	s, _ := newStore(t)
	payloads := []string{`{"v": "a"}`, `{"v": "b"}`}
	const n = 20

	type outcome struct {
		job     store.Job
		created bool
		err     error
		payload string
	}
	results := make([]outcome, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := payloads[i%2]
			<-start
			job, created, err := s.CreateJob(ctx, "shared-key", json.RawMessage(p))
			results[i] = outcome{job, created, err, p}
		}()
	}
	close(start)
	wg.Wait()

	var winner *outcome
	for i := range results {
		if results[i].created {
			if winner != nil {
				t.Fatalf("two requests created a job: %d and %d", winner.job.ID, results[i].job.ID)
			}
			winner = &results[i]
		}
	}
	if winner == nil {
		t.Fatal("no request created the job")
	}
	for _, r := range results {
		if r.created {
			continue
		}
		switch {
		case r.payload == winner.payload && r.err != nil:
			t.Errorf("same payload as winner: err = %v, want nil", r.err)
		case r.payload != winner.payload && !errors.Is(r.err, store.ErrIdempotencyConflict):
			t.Errorf("different payload from winner: err = %v, want ErrIdempotencyConflict", r.err)
		case r.job.ID != winner.job.ID:
			t.Errorf("got job %d, want %d", r.job.ID, winner.job.ID)
		}
	}
}

// Values that are valid JSON (or valid Go strings) but that PostgreSQL
// refuses to store are reported as ErrInvalidInput, not as internal errors.
func TestCreateJobRejectsUnstorableValues(t *testing.T) {
	s, pool := newStore(t)
	cases := map[string]struct{ key, payload string }{
		"NUL byte in key":      {"a\x00b", `{}`},
		"\\u0000 in payload":   {"k1", `{"s": "\u0000"}`},
		"lone surrogate":       {"k2", `{"s": "\ud800"}`},
		"number out of range":  {"k3", `{"n": 1e200000}`},
		"nesting beyond limit": {"k4", strings.Repeat("[", 20000) + strings.Repeat("]", 20000)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := s.CreateJob(ctx, c.key, json.RawMessage(c.payload))
			if !errors.Is(err, store.ErrInvalidInput) {
				t.Errorf("CreateJob: err = %v, want ErrInvalidInput", err)
			}
		})
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("jobs stored = %d, want 0", n)
	}
}

func TestGetJobNotFound(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.GetJob(ctx, 12345); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetJob(missing): err = %v, want ErrNotFound", err)
	}
}

func TestClaimJobNothingAvailable(t *testing.T) {
	s, _ := newStore(t)
	if _, err := s.ClaimJob(ctx, "w1", lease); !errors.Is(err, store.ErrNoJobAvailable) {
		t.Fatalf("ClaimJob on empty queue: err = %v, want ErrNoJobAvailable", err)
	}
}

func TestClaimJobLeasesOldestJob(t *testing.T) {
	s, _ := newStore(t)
	first := mustCreate(t, s, "k1", `{"n": 1}`)
	mustCreate(t, s, "k2", `{"n": 2}`)

	c := mustClaim(t, s, "w1")
	if c.JobID != first.ID || c.Attempt != 1 || c.WorkerID != "w1" || string(c.Payload) != `{"n": 1}` {
		t.Errorf("claim = %+v, want job %d attempt 1 by w1", c, first.ID)
	}

	job, err := s.GetJob(ctx, c.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if job.Status != store.StatusProcessing || job.AttemptCount != 1 {
		t.Errorf("claimed job = %s attempt %d, want processing attempt 1", job.Status, job.AttemptCount)
	}
	if job.LeasedBy == nil || *job.LeasedBy != "w1" {
		t.Errorf("leased_by = %v, want w1", job.LeasedBy)
	}
	if job.LeaseUntil == nil || !job.LeaseUntil.After(job.UpdatedAt) {
		t.Errorf("lease_until = %v, want after updated_at %v", job.LeaseUntil, job.UpdatedAt)
	}
}

func TestClaimJobSkipsActiveLease(t *testing.T) {
	s, _ := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	mustClaim(t, s, "w1")

	if _, err := s.ClaimJob(ctx, "w2", lease); !errors.Is(err, store.ErrNoJobAvailable) {
		t.Fatalf("claim of actively leased job: err = %v, want ErrNoJobAvailable", err)
	}
}

func TestClaimJobReclaimsExpiredLease(t *testing.T) {
	s, pool := newStore(t)
	job := mustCreate(t, s, "k1", `{}`)
	c1 := mustClaim(t, s, "w1")

	testdb.ExpireLease(t, pool, c1.JobID)

	c2 := mustClaim(t, s, "w2")
	if c2.JobID != job.ID || c2.Attempt != 2 || c2.WorkerID != "w2" {
		t.Errorf("reclaim = %+v, want job %d attempt 2 by w2", c2, job.ID)
	}
}

// Several workers drain the queue concurrently. Every job must be claimed
// exactly once.
func TestClaimJobConcurrentClaimsAreExclusive(t *testing.T) {
	s, _ := newStore(t)
	const jobs, workers = 50, 8
	for i := range jobs {
		mustCreate(t, s, fmt.Sprintf("k%d", i), `{}`)
	}

	var mu sync.Mutex
	claimedBy := make(map[int64]string)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("w%d", w)
			for {
				c, err := s.ClaimJob(ctx, id, lease)
				if errors.Is(err, store.ErrNoJobAvailable) {
					return
				}
				if err != nil {
					t.Errorf("ClaimJob: %v", err)
					return
				}
				mu.Lock()
				if prev, dup := claimedBy[c.JobID]; dup {
					t.Errorf("job %d claimed by both %s and %s", c.JobID, prev, id)
				}
				claimedBy[c.JobID] = id
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(claimedBy) != jobs {
		t.Errorf("claimed %d distinct jobs, want %d", len(claimedBy), jobs)
	}
}

func TestCompleteJobRecordsEffectAndCompletes(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")

	if err := s.CompleteJob(ctx, c, "done"); err != nil {
		t.Fatalf("CompleteJob: %v", err)
	}

	job, err := s.GetJob(ctx, c.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if job.Status != store.StatusCompleted || job.LeasedBy != nil || job.LeaseUntil != nil {
		t.Errorf("completed job = %+v, want completed with lease cleared", job)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

func TestCompleteJobTwiceIsRejected(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")
	if err := s.CompleteJob(ctx, c, "done"); err != nil {
		t.Fatalf("first CompleteJob: %v", err)
	}

	if err := s.CompleteJob(ctx, c, "done"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("second CompleteJob: err = %v, want ErrLeaseLost", err)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

func TestCompleteJobRejectsExpiredLease(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")
	testdb.ExpireLease(t, pool, c.JobID)

	if err := s.CompleteJob(ctx, c, "done"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("CompleteJob after expiry: err = %v, want ErrLeaseLost", err)
	}
	job, err := s.GetJob(ctx, c.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if job.Status != store.StatusProcessing {
		t.Errorf("status = %s, want processing (still recoverable)", job.Status)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}
}

// Regression: a completion that starts while the lease is valid, then waits
// for the job's row lock until after the lease expires, must be rejected.
// With now() (fixed at transaction start) it was wrongly accepted.
//
// This test waits for real time to pass lease_until (about one second); it
// synchronizes on PostgreSQL's lock state rather than on sleeps.
func TestCompleteJobRejectsLeaseExpiredWhileWaitingForLock(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c, err := s.ClaimJob(ctx, "w1", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Hold the job's row lock in another transaction without changing the row.
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(ctx)
	var blockerPID int
	if err := blocker.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID); err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`, c.JobID); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- s.CompleteJob(ctx, c, "late") }()

	// Wait until the completion is blocked on the blocker's lock...
	waitFor(t, "completion to block on the row lock", func() bool {
		var n int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`,
			blockerPID).Scan(&n)
		return err == nil && n > 0
	})
	// ...then until the lease has expired by the database clock.
	waitFor(t, "lease to expire", func() bool {
		var expired bool
		err := pool.QueryRow(ctx,
			`SELECT lease_until <= clock_timestamp() FROM jobs WHERE id = $1`, c.JobID).Scan(&expired)
		return err == nil && expired
	})

	if err := blocker.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("CompleteJob after lease expired during lock wait: err = %v, want ErrLeaseLost", err)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}
}

// A worker stalls inside its completion transaction while holding the job's
// row lock, and its lease expires. Because the claim query skips locked rows,
// no other worker can recover the job until the lock is released. The
// server-enforced completion timeout must end the stalled transaction so the
// job is reclaimed, with exactly one effect in the end.
func TestStalledCompletionReleasesLockAfterTimeout(t *testing.T) {
	testdb.Require(t)

	// stall makes CompleteJob block right after taking the row lock until
	// release is closed. It returns the store and a channel that receives
	// CompleteJob's result.
	stall := func(t *testing.T, s *store.Store, c store.Claim, locked, release chan struct{}) chan error {
		stalled := store.WithAfterLockHook(s, func() { close(locked); <-release })
		done := make(chan error, 1)
		go func() { done <- stalled.CompleteJob(ctx, c, "stalled") }()
		<-locked
		return done
	}

	// Without an effective timeout, the expired job cannot be reclaimed while
	// the stalled transaction holds its lock. (A one-minute timeout cannot
	// fire during this phase, so the result is deterministic.)
	t.Run("problem: lock blocks recovery", func(t *testing.T) {
		base, pool := newStore(t)
		s, err := base.WithCompletionTimeout(time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		mustCreate(t, s, "k1", `{}`)
		c := mustClaim(t, s, "w1")
		testdb.ExpireLease(t, pool, c.JobID)

		locked, release := make(chan struct{}), make(chan struct{})
		done := stall(t, s, c, locked, release)

		if _, err := s.ClaimJob(ctx, "w2", lease); !errors.Is(err, store.ErrNoJobAvailable) {
			t.Fatalf("claim of expired but locked job: err = %v, want ErrNoJobAvailable", err)
		}

		close(release)
		if err := <-done; !errors.Is(err, store.ErrLeaseLost) {
			t.Errorf("stalled CompleteJob: err = %v, want ErrLeaseLost (lease expired)", err)
		}
	})

	// With a short completion timeout, PostgreSQL terminates the stalled
	// session, the lock is released, and another worker recovers the job.
	t.Run("fix: timeout releases lock", func(t *testing.T) {
		base, pool := newStore(t)
		s, err := base.WithCompletionTimeout(300 * time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		mustCreate(t, s, "k1", `{}`)
		c := mustClaim(t, s, "w1")
		testdb.ExpireLease(t, pool, c.JobID)

		locked, release := make(chan struct{}), make(chan struct{})
		done := stall(t, s, c, locked, release)
		defer func() {
			select {
			case <-release:
			default:
				close(release)
			}
		}()

		// Wait for the server to end the stalled transaction; observable as
		// the job becoming claimable again.
		var retry store.Claim
		waitFor(t, "stalled transaction to be terminated", func() bool {
			var err error
			retry, err = s.ClaimJob(ctx, "w2", lease)
			return err == nil
		})
		if retry.JobID != c.JobID || retry.Attempt != c.Attempt+1 {
			t.Fatalf("reclaim = %+v, want job %d attempt %d", retry, c.JobID, c.Attempt+1)
		}

		// The stalled worker wakes up on a dead connection and records nothing.
		close(release)
		if err := <-done; err == nil {
			t.Fatal("stalled CompleteJob succeeded after its transaction was terminated")
		}
		if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
			t.Errorf("effects after terminated transaction = %d, want 0", n)
		}

		if err := s.CompleteJob(ctx, retry, "recovered"); err != nil {
			t.Fatalf("recovering CompleteJob: %v", err)
		}
		if n := testdb.CountEffects(t, pool, c.JobID); n != 1 {
			t.Errorf("effects after recovery = %d, want 1", n)
		}
	})
}

func TestWithCompletionTimeoutRejectsInvalidValues(t *testing.T) {
	for _, d := range []time.Duration{
		0, -time.Second, time.Microsecond,
		store.MaxCompletionTimeout + time.Millisecond, // 2147483648ms
		10000 * time.Hour,
	} {
		if _, err := store.New(nil).WithCompletionTimeout(d); err == nil {
			t.Errorf("WithCompletionTimeout(%v) succeeded, want error", d)
		}
	}
}

func TestWithCompletionTimeoutAcceptsBoundaries(t *testing.T) {
	if got := store.MaxCompletionTimeout.Milliseconds(); got != 2147483647 {
		t.Fatalf("MaxCompletionTimeout = %dms, want 2147483647ms", got)
	}
	for _, d := range []time.Duration{time.Millisecond, store.MaxCompletionTimeout} {
		if _, err := store.New(nil).WithCompletionTimeout(d); err != nil {
			t.Errorf("WithCompletionTimeout(%v): %v", d, err)
		}
	}
}

// The largest accepted timeout must also be accepted by PostgreSQL itself,
// so a completion using it succeeds.
func TestCompleteJobWithMaxCompletionTimeout(t *testing.T) {
	base, pool := newStore(t)
	s, err := base.WithCompletionTimeout(store.MaxCompletionTimeout)
	if err != nil {
		t.Fatal(err)
	}
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")
	if err := s.CompleteJob(ctx, c, "done"); err != nil {
		t.Fatalf("CompleteJob with MaxCompletionTimeout: %v", err)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

// waitFor polls cond until it is true, failing the test after a generous
// deadline. It is for waiting on observable state, not for timing.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The same worker ID reclaims its own expired job (for example, a worker
// restarted with a fixed ID). Only the attempt number distinguishes the stale
// claim from the current one, so this isolates attempt fencing.
func TestCompleteJobFencesStaleAttemptFromSameWorker(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	stale := mustClaim(t, s, "w1")
	testdb.ExpireLease(t, pool, stale.JobID)
	current := mustClaim(t, s, "w1")
	if current.JobID != stale.JobID || current.Attempt != stale.Attempt+1 {
		t.Fatalf("reclaim = %+v, want job %d attempt %d", current, stale.JobID, stale.Attempt+1)
	}

	if err := s.CompleteJob(ctx, stale, "stale"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale attempt CompleteJob: err = %v, want ErrLeaseLost", err)
	}
	if err := s.CompleteJob(ctx, current, "current"); err != nil {
		t.Fatalf("current attempt CompleteJob: %v", err)
	}
	var result string
	if err := pool.QueryRow(ctx,
		`SELECT result FROM job_effects WHERE job_id = $1`, current.JobID).Scan(&result); err != nil {
		t.Fatal(err)
	}
	if result != "current" {
		t.Errorf("effect result = %q, want %q", result, "current")
	}
}

// The effect INSERT fails after the status UPDATE has already succeeded in
// the same transaction. The whole transaction must roll back: the job stays
// processing under the same lease, no effect exists, and the job is later
// recovered normally.
func TestCompleteJobRollsBackWhenEffectInsertFails(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")

	// Fault injection, local to this test's schema: reject every effect.
	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION fail_effect() RETURNS trigger LANGUAGE plpgsql AS
		$$ BEGIN RAISE EXCEPTION 'injected effect failure'; END $$;
		CREATE TRIGGER fail_effect BEFORE INSERT ON job_effects
		FOR EACH ROW EXECUTE FUNCTION fail_effect();`); err != nil {
		t.Fatalf("install failure trigger: %v", err)
	}

	err := s.CompleteJob(ctx, c, "done")
	if err == nil || errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("CompleteJob with failing effect: err = %v, want an effect error", err)
	}

	job, err := s.GetJob(ctx, c.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != store.StatusProcessing || job.AttemptCount != 1 ||
		job.LeasedBy == nil || *job.LeasedBy != "w1" || job.LeaseUntil == nil {
		t.Errorf("after rollback job = %+v, want processing, attempt 1, leased by w1", job)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}

	// Remove the fault; the abandoned job is recovered by the normal path.
	if _, err := pool.Exec(ctx, `DROP TRIGGER fail_effect ON job_effects`); err != nil {
		t.Fatal(err)
	}
	testdb.ExpireLease(t, pool, c.JobID)
	retry := mustClaim(t, s, "w2")
	if retry.JobID != c.JobID || retry.Attempt != 2 {
		t.Fatalf("retry claim = %+v, want job %d attempt 2", retry, c.JobID)
	}
	if err := s.CompleteJob(ctx, retry, "done"); err != nil {
		t.Fatalf("retry CompleteJob: %v", err)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 1 {
		t.Errorf("effects after recovery = %d, want 1", n)
	}
}

func TestCompleteJobRejectsWrongWorker(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c := mustClaim(t, s, "w1")

	impostor := c
	impostor.WorkerID = "w2"
	if err := s.CompleteJob(ctx, impostor, "done"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("CompleteJob by non-owner: err = %v, want ErrLeaseLost", err)
	}
	if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}
}

// Worker w1 stalls past its lease, w2 reclaims the job, then w1 wakes up and
// tries to complete. The attempt fencing token must reject w1, even though
// the job is still processing and w2's lease is valid.
func TestCompleteJobRejectsStaleAttemptAfterReclaim(t *testing.T) {
	s, pool := newStore(t)
	mustCreate(t, s, "k1", `{}`)
	c1 := mustClaim(t, s, "w1")
	testdb.ExpireLease(t, pool, c1.JobID)
	c2 := mustClaim(t, s, "w2")

	if err := s.CompleteJob(ctx, c1, "from w1"); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale CompleteJob: err = %v, want ErrLeaseLost", err)
	}
	if err := s.CompleteJob(ctx, c2, "from w2"); err != nil {
		t.Fatalf("current CompleteJob: %v", err)
	}
	if n := testdb.CountEffects(t, pool, c1.JobID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}
