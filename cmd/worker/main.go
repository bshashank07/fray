// Command worker runs one Fray worker.
//
// Environment:
//
//	DATABASE_URL         PostgreSQL connection URL (required)
//	FRAY_WORKER_ID       lease owner ID (default "<hostname>-<pid>")
//	FRAY_LEASE_DURATION  job lease, Go duration syntax (default "30s")
//	FRAY_POLL_INTERVAL   idle poll interval (default "500ms")
//	FRAY_COMPLETION_TIMEOUT  server-enforced limit on each completion
//	                     transaction; shorter than the lease and at most
//	                     2147483647ms (default "5s")
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fray/internal/store"
	"fray/internal/worker"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := configFromEnv()
	if err != nil {
		return err
	}
	// Always empty in a normal build; only a -tags faultinject build can
	// return hooks (see fault_on.go).
	if cfg.Hooks, err = faultHooks(log, cfg.ID); err != nil {
		return err
	}

	pool, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return err
	}

	w, err := worker.New(store.New(pool), cfg, log)
	if err != nil {
		return err
	}
	return w.Run(ctx)
}

func configFromEnv() (worker.Config, error) {
	cfg := worker.Config{ID: os.Getenv("FRAY_WORKER_ID")}
	if cfg.ID == "" {
		host, err := os.Hostname()
		if err != nil {
			host = "worker"
		}
		cfg.ID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}

	var err error
	if cfg.LeaseDuration, err = durationEnv("FRAY_LEASE_DURATION", 30*time.Second); err != nil {
		return cfg, err
	}
	if cfg.PollInterval, err = durationEnv("FRAY_POLL_INTERVAL", 500*time.Millisecond); err != nil {
		return cfg, err
	}
	if cfg.CompletionTimeout, err = durationEnv("FRAY_COMPLETION_TIMEOUT", store.DefaultCompletionTimeout); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func durationEnv(name string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return d, nil
}
