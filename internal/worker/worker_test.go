package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
	"fray/internal/testdb"
	"fray/internal/worker"
)

var ctx = context.Background()

func newWorker(t *testing.T, poll time.Duration) (*worker.Worker, *store.Store, *pgxpool.Pool) {
	t.Helper()
	t.Parallel()
	pool := testdb.New(t)
	s := store.New(pool)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := worker.New(s, worker.Config{
		ID:                "test-worker",
		LeaseDuration:     5 * time.Minute, // never expires on its own in a test
		PollInterval:      poll,
		CompletionTimeout: 5 * time.Second,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	return w, s, pool
}

func TestNewValidatesConfig(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	bad := []worker.Config{
		{LeaseDuration: time.Minute, PollInterval: time.Second, CompletionTimeout: time.Second},
		{ID: "w", PollInterval: time.Second, CompletionTimeout: time.Second},
		{ID: "w", LeaseDuration: time.Minute, CompletionTimeout: time.Second},
		{ID: "w", LeaseDuration: time.Minute, PollInterval: time.Second},
		{ID: "w", LeaseDuration: time.Minute, PollInterval: time.Second, CompletionTimeout: time.Minute},
		{ID: "w", LeaseDuration: time.Minute, PollInterval: time.Second, CompletionTimeout: 2 * time.Minute},
	}
	for _, cfg := range bad {
		if _, err := worker.New(nil, cfg, log); err == nil {
			t.Errorf("New(%+v) succeeded, want error", cfg)
		}
	}
}

// With a lease long enough that the "shorter than the lease" check passes,
// the worker must still refuse a completion timeout PostgreSQL cannot accept,
// at construction time, before it polls for any job.
func TestNewRejectsCompletionTimeoutBeyondPostgresLimit(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := worker.Config{
		ID:            "w",
		LeaseDuration: 10000 * time.Hour, // longer than both timeouts below
		PollInterval:  time.Second,
	}

	cfg.CompletionTimeout = store.MaxCompletionTimeout + time.Millisecond
	_, err := worker.New(store.New(nil), cfg, log)
	if err == nil || !strings.Contains(err.Error(), "transaction_timeout") {
		t.Errorf("New with %v: err = %v, want PostgreSQL limit error", cfg.CompletionTimeout, err)
	}

	cfg.CompletionTimeout = store.MaxCompletionTimeout
	if _, err := worker.New(store.New(nil), cfg, log); err != nil {
		t.Errorf("New with %v: %v", cfg.CompletionTimeout, err)
	}
}

func TestProcessCompactsWithoutDecoding(t *testing.T) {
	cases := map[string]struct{ in, want string }{
		"whitespace":       {`{ "b": 2, "a": [1, 2] }`, `{"b":2,"a":[1,2]}`},
		"beyond float64":   {`{"n": 9007199254740993}`, `{"n":9007199254740993}`},
		"float64 overflow": {`{"n": 1e400}`, `{"n":1e400}`},
		"trailing zeros":   {`{"n": 1.10}`, `{"n":1.10}`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := worker.Process(json.RawMessage(c.in))
			if err != nil {
				t.Fatalf("Process(%s): %v", c.in, err)
			}
			if got != c.want {
				t.Errorf("Process(%s) = %s, want %s", c.in, got, c.want)
			}
		})
	}
}

// Regression: numbers that float64 cannot represent exactly must reach the
// persisted effect unchanged (apart from PostgreSQL's own JSONB number
// normalization: 1e400 is stored as its 401-digit integer form).
func TestRunOncePreservesNumericPrecision(t *testing.T) {
	w, s, pool := newWorker(t, time.Second)
	big := "1" + strings.Repeat("0", 400)
	cases := []struct {
		key, payload, wantResult string
	}{
		{"int", `{"n": 9007199254740993}`, `{"n":9007199254740993}`},
		{"huge", `{"n": 1e400}`, `{"n":` + big + `}`},
	}
	for _, c := range cases {
		job, _, err := s.CreateJob(ctx, c.key, json.RawMessage(c.payload))
		if err != nil {
			t.Fatalf("CreateJob(%s): %v", c.payload, err)
		}
		if claimed, err := w.RunOnce(ctx); !claimed || err != nil {
			t.Fatalf("RunOnce for %s = %v, %v; want true, nil", c.payload, claimed, err)
		}
		var result string
		if err := pool.QueryRow(ctx,
			`SELECT result FROM job_effects WHERE job_id = $1`, job.ID).Scan(&result); err != nil {
			t.Fatalf("load effect for %s: %v", c.payload, err)
		}
		if result != c.wantResult {
			t.Errorf("effect for %s = %s, want %s", c.payload, result, c.wantResult)
		}
	}
}

func TestRunOnceEmptyQueue(t *testing.T) {
	w, _, _ := newWorker(t, time.Second)
	claimed, err := w.RunOnce(ctx)
	if claimed || err != nil {
		t.Errorf("RunOnce on empty queue = %v, %v; want false, nil", claimed, err)
	}
}

func TestRunOnceCompletesJobWithOneEffect(t *testing.T) {
	w, s, pool := newWorker(t, time.Second)
	job, _, err := s.CreateJob(ctx, "k1", json.RawMessage(`{"amount": 5}`))
	if err != nil {
		t.Fatal(err)
	}

	claimed, err := w.RunOnce(ctx)
	if !claimed || err != nil {
		t.Fatalf("RunOnce = %v, %v; want true, nil", claimed, err)
	}

	got, err := s.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusCompleted || got.AttemptCount != 1 {
		t.Errorf("job = %s attempt %d, want completed attempt 1", got.Status, got.AttemptCount)
	}
	var result string
	if err := pool.QueryRow(ctx,
		`SELECT result FROM job_effects WHERE job_id = $1`, job.ID).Scan(&result); err != nil {
		t.Fatalf("load effect: %v", err)
	}
	if result != `{"amount":5}` {
		t.Errorf("effect result = %s", result)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

// A job abandoned by a crashed worker (claimed, never completed) is picked up
// by a worker once its lease expires.
func TestRunOnceRecoversAbandonedJob(t *testing.T) {
	w, s, pool := newWorker(t, time.Second)
	job, _, err := s.CreateJob(ctx, "k1", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimJob(ctx, "crashed-worker", time.Minute); err != nil {
		t.Fatal(err)
	}

	if claimed, err := w.RunOnce(ctx); claimed || err != nil {
		t.Fatalf("RunOnce with active lease = %v, %v; want false, nil", claimed, err)
	}

	testdb.ExpireLease(t, pool, job.ID)
	if claimed, err := w.RunOnce(ctx); !claimed || err != nil {
		t.Fatalf("RunOnce after expiry = %v, %v; want true, nil", claimed, err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusCompleted || got.AttemptCount != 2 {
		t.Errorf("job = %s attempt %d, want completed attempt 2", got.Status, got.AttemptCount)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

// Run drains the queue and returns cleanly when its context is cancelled.
func TestRunProcessesQueueAndStops(t *testing.T) {
	w, s, pool := newWorker(t, 10*time.Millisecond)
	const n = 10
	for i := range n {
		if _, _, err := s.CreateJob(ctx, fmt.Sprintf("k%d", i), json.RawMessage(`{}`)); err != nil {
			t.Fatal(err)
		}
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	// Generous deadline: this waits for the queue to drain, it does not
	// depend on lease timing.
	deadline := time.Now().Add(30 * time.Second)
	for {
		var completed int
		if err := pool.QueryRow(ctx,
			`SELECT count(*) FROM jobs WHERE status = 'completed'`).Scan(&completed); err != nil {
			t.Fatal(err)
		}
		if completed == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d jobs completed before deadline", completed, n)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}

	var effects int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM job_effects`).Scan(&effects); err != nil {
		t.Fatal(err)
	}
	if effects != n {
		t.Errorf("effects = %d, want %d", effects, n)
	}
}

// The AfterClaim hook runs once, after the claim is committed and before the
// job is processed or completed. When it returns normally, the job completes.
func TestAfterClaimHookRunsBetweenClaimAndProcessing(t *testing.T) {
	pool := testdb.New(t)
	t.Parallel()
	s := store.New(pool)
	job, _, err := s.CreateJob(ctx, "k1", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}

	var calls []store.Claim
	w := newHookedWorker(t, s, worker.Hooks{AfterClaim: func(ctx context.Context, c store.Claim) {
		calls = append(calls, c)
		got, err := s.GetJob(ctx, c.JobID)
		if err != nil {
			t.Errorf("GetJob in hook: %v", err)
			return
		}
		if got.Status != store.StatusProcessing || got.AttemptCount != 1 {
			t.Errorf("in hook: job = %s attempt %d, want processing attempt 1 (claim committed)", got.Status, got.AttemptCount)
		}
		if n := testdb.CountEffects(t, pool, c.JobID); n != 0 {
			t.Errorf("in hook: effects = %d, want 0 (not yet processed)", n)
		}
	}})

	if claimed, err := w.RunOnce(ctx); !claimed || err != nil {
		t.Fatalf("RunOnce = %v, %v; want true, nil", claimed, err)
	}
	if len(calls) != 1 || calls[0].JobID != job.ID || calls[0].Attempt != 1 {
		t.Fatalf("hook calls = %+v, want one call for job %d attempt 1", calls, job.ID)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 1 {
		t.Errorf("effects after RunOnce = %d, want 1", n)
	}
}

// If the worker is stopped while blocked in the hook, it abandons the job:
// nothing is processed, and the job stays processing for later recovery.
func TestAfterClaimHookStopAbandonsJob(t *testing.T) {
	pool := testdb.New(t)
	t.Parallel()
	s := store.New(pool)
	job, _, err := s.CreateJob(ctx, "k1", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	w := newHookedWorker(t, s, worker.Hooks{AfterClaim: func(ctx context.Context, _ store.Claim) {
		cancel()     // a stop signal arrives while paused at the fault point
		<-ctx.Done() // the hook blocks until the worker is stopped
	}})

	claimed, err := w.RunOnce(runCtx)
	if !claimed || !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce = %v, %v; want true, context.Canceled", claimed, err)
	}
	got, err := s.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusProcessing || got.AttemptCount != 1 {
		t.Errorf("job = %s attempt %d, want processing attempt 1", got.Status, got.AttemptCount)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}
}

func newHookedWorker(t *testing.T, s *store.Store, h worker.Hooks) *worker.Worker {
	t.Helper()
	w, err := worker.New(s, worker.Config{
		ID:                "test-worker",
		LeaseDuration:     5 * time.Minute,
		PollInterval:      time.Second,
		CompletionTimeout: 5 * time.Second,
		Hooks:             h,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return w
}
