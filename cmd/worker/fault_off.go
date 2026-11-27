//go:build !faultinject

package main

import (
	"log/slog"

	"fray/internal/worker"
)

// faultHooks returns no hooks. A normal build contains no fault-injection
// code and does not read FRAY_FAULT_POINT at all.
func faultHooks(*slog.Logger, string) (worker.Hooks, error) {
	return worker.Hooks{}, nil
}
