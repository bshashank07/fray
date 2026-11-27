//go:build faultinject

// This file is compiled only into test builds (go build -tags faultinject).
// It lets an experiment harness stop a real worker process at a named point.
// It must never be part of a production or deployed build.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"

	"fray/internal/store"
	"fray/internal/worker"
)

// Fault points that FRAY_FAULT_POINT may name.
const faultAfterClaim = "after-claim"

// exitMarkerFailed is the exit status when the fault marker cannot be
// written. The harness synchronizes on the marker, so pausing without it
// would leave the experiment waiting for a signal that never comes.
const exitMarkerFailed = 3

// faultMarker is the line printed to stderr when a fault point is reached.
// The harness waits for it before acting on the process.
type faultMarker struct {
	Point    string `json:"fray_fault"`
	JobID    int64  `json:"job_id"`
	Attempt  int    `json:"attempt"`
	WorkerID string `json:"worker_id"`
	PID      int    `json:"pid"`
}

// faultHooks reads FRAY_FAULT_POINT. Empty means no fault; an unknown name is
// an error, so a misspelled experiment fails instead of silently running
// without its fault.
func faultHooks(log *slog.Logger, workerID string) (worker.Hooks, error) {
	point := os.Getenv("FRAY_FAULT_POINT")
	log.Warn("fault-injection build", "fault_point", point)
	switch point {
	case "":
		return worker.Hooks{}, nil
	case faultAfterClaim:
		return worker.Hooks{AfterClaim: func(ctx context.Context, c store.Claim) {
			pause(ctx, log, faultAfterClaim, workerID, c)
		}}, nil
	default:
		return worker.Hooks{}, fmt.Errorf("unknown FRAY_FAULT_POINT %q (supported: %q)", point, faultAfterClaim)
	}
}

// pause announces that the fault point was reached, then blocks until the
// worker is stopped. A SIGKILL ends the process here; a SIGTERM cancels ctx,
// and the worker abandons the job without processing it. If the marker cannot
// be written in full, the process exits with exitMarkerFailed instead of
// pausing unannounced; the job is left processing, as after a crash.
func pause(ctx context.Context, log *slog.Logger, point, workerID string, c store.Claim) {
	line, err := json.Marshal(faultMarker{
		Point: point, JobID: c.JobID, Attempt: c.Attempt, WorkerID: workerID, PID: os.Getpid(),
	})
	if err != nil {
		panic(err) // cannot happen for this struct
	}
	line = append(line, '\n')
	// One write, so the line cannot interleave with log output.
	if n, err := os.Stderr.Write(line); err != nil || n != len(line) {
		log.Error("cannot write fault marker; exiting", "point", point, "written", n, "err", err)
		os.Exit(exitMarkerFailed)
	}
	<-ctx.Done()
}
