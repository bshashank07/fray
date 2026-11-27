// Package worker claims and processes Fray jobs.
//
// Each job goes through three steps, kept as separate functions so that later
// fault-injection tests can stop a worker between any two of them:
//
//  1. Claim    — lease a job (committed on its own).
//  2. Process  — compute the job's result (pure, no side effects).
//  3. Complete — record the effect and mark the job completed (one transaction).
//
// If the worker dies after Claim but before Complete commits, the job stays
// "processing" until its lease expires, after which any worker reclaims it.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"fray/internal/store"
)

// Config controls a worker.
type Config struct {
	// ID identifies this worker in job leases. It should be unique per
	// running worker process.
	ID string
	// LeaseDuration is how long a claimed job is reserved for this worker.
	// Jobs must finish well within it; lease renewal is not implemented.
	LeaseDuration time.Duration
	// PollInterval is how long to wait before polling again when the queue
	// is empty or the database returned an error.
	PollInterval time.Duration
	// CompletionTimeout is the server-enforced limit on each completion
	// transaction (see store.WithCompletionTimeout). It must be shorter than
	// LeaseDuration, so that a stalled worker's row lock is released no
	// later than roughly when its lease expires.
	CompletionTimeout time.Duration
	// Hooks are fault-injection points for tests. They are all nil in a
	// production build (see cmd/worker), and nil hooks do nothing.
	Hooks Hooks
}

// Hooks are optional callbacks at fixed points in RunOnce, used only to
// inject faults in tests. A hook may block; when it returns, RunOnce stops
// if ctx has been cancelled.
type Hooks struct {
	// AfterClaim runs after the claim has been committed, before the job is
	// processed or completed.
	AfterClaim func(ctx context.Context, c store.Claim)
}

// Worker processes jobs one at a time.
type Worker struct {
	store *store.Store
	cfg   Config
	log   *slog.Logger
}

// New returns a Worker. It returns an error if cfg is incomplete.
func New(s *store.Store, cfg Config, log *slog.Logger) (*Worker, error) {
	switch {
	case cfg.ID == "":
		return nil, errors.New("worker ID is required")
	case cfg.LeaseDuration <= 0:
		return nil, errors.New("lease duration must be positive")
	case cfg.PollInterval <= 0:
		return nil, errors.New("poll interval must be positive")
	case cfg.CompletionTimeout <= 0 || cfg.CompletionTimeout >= cfg.LeaseDuration:
		return nil, fmt.Errorf("completion timeout must be positive and shorter than the lease (%v), got %v",
			cfg.LeaseDuration, cfg.CompletionTimeout)
	}
	s, err := s.WithCompletionTimeout(cfg.CompletionTimeout)
	if err != nil {
		return nil, err
	}
	return &Worker{store: s, cfg: cfg, log: log.With("worker", cfg.ID)}, nil
}

// Run processes jobs until ctx is cancelled. When stopped mid-job, the job is
// abandoned and its lease expires: the same recovery path as a crash.
func (w *Worker) Run(ctx context.Context) error {
	w.log.Info("worker started", "lease", w.cfg.LeaseDuration, "poll", w.cfg.PollInterval,
		"completion_timeout", w.cfg.CompletionTimeout)
	for {
		processed, err := w.RunOnce(ctx)
		if ctx.Err() != nil {
			w.log.Info("worker stopped")
			return nil
		}
		if err != nil {
			w.log.Error("job failed", "err", err)
		}
		if processed && err == nil {
			continue // more work may be waiting
		}
		select {
		case <-ctx.Done():
			w.log.Info("worker stopped")
			return nil
		case <-time.After(w.cfg.PollInterval):
		}
	}
}

// RunOnce claims and processes at most one job. It reports whether a job
// was claimed.
func (w *Worker) RunOnce(ctx context.Context) (claimed bool, err error) {
	c, err := w.store.ClaimJob(ctx, w.cfg.ID, w.cfg.LeaseDuration)
	if errors.Is(err, store.ErrNoJobAvailable) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	log := w.log.With("job", c.JobID, "attempt", c.Attempt)
	log.Info("job claimed")

	if h := w.cfg.Hooks.AfterClaim; h != nil {
		h(ctx, c)
		if err := ctx.Err(); err != nil {
			// Stopped at the fault point: abandon the job, like a crash.
			return true, err
		}
	}

	result, err := Process(c.Payload)
	if err != nil {
		// The job is left processing; it will be retried after the lease
		// expires. Permanent failure handling is a later milestone.
		return true, fmt.Errorf("process job %d: %w", c.JobID, err)
	}

	if err := w.store.CompleteJob(ctx, c, result); err != nil {
		return true, fmt.Errorf("complete job %d: %w", c.JobID, err)
	}
	log.Info("job completed")
	return true, nil
}

// Process is the business operation: deliberately trivial and deterministic
// so correctness is easy to check. The result is the payload as stored by
// PostgreSQL, with insignificant whitespace removed.
//
// It works on the JSON text and never decodes values, so numbers keep their
// exact digits (decoding into float64 would round 9007199254740993 and fail
// on 1e400, both of which PostgreSQL accepts).
func Process(payload json.RawMessage) (string, error) {
	var buf bytes.Buffer
	if err := json.Compact(&buf, payload); err != nil {
		return "", fmt.Errorf("compact payload: %w", err)
	}
	return buf.String(), nil
}
