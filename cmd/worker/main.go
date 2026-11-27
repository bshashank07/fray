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
//	FRAY_REQUIRE_SCHEMA  if set, every database connection must have exactly
//	                     this schema as its effective search path
//	                     (current_schemas(false)); checked on each new
//	                     connection, and the worker exits if its first
//	                     connection fails, before it migrates or claims
//	                     anything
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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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

	requiredSchema := os.Getenv("FRAY_REQUIRE_SCHEMA")
	pool, err := openPool(ctx, dbURL, requiredSchema)
	if err != nil {
		return err
	}
	defer pool.Close()
	if requiredSchema != "" {
		// openPool's ping made a first connection, which passed the check.
		log.Info("database schema verified", "schema", requiredSchema)
	}
	if err := store.Migrate(ctx, pool); err != nil {
		return err
	}

	w, err := worker.New(store.New(pool), cfg, log)
	if err != nil {
		return err
	}
	return w.Run(ctx)
}

// openPool opens the worker's connection pool. If requiredSchema is set,
// every new connection must pass checkSchema before it enters the pool, so a
// connection opened later (after a failure, or as the pool grows) is checked
// too. A failing first connection makes openPool fail, before the worker
// migrates or claims anything; a later one fails only the operation that
// asked for it.
func openPool(ctx context.Context, dbURL, requiredSchema string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	if requiredSchema != "" {
		cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			return checkSchema(ctx, conn, requiredSchema)
		}
	}
	return store.OpenConfig(ctx, cfg)
}

// schemaCheckTimeout bounds each FRAY_REQUIRE_SCHEMA check.
const schemaCheckTimeout = 10 * time.Second

// checkSchema fails unless the connection's effective search path, the
// existing schemas that unqualified SQL such as Fray's can resolve to
// (current_schemas(false)), is exactly want. Requiring want alone, not just
// first, means no other schema (such as public) can satisfy an unqualified
// name that want lacks.
//
// The implicit schemas are not listed: pg_catalog holds only system objects,
// and pg_temp exists only after a session creates temporary objects, which
// Fray never does (and none exist when a connection is new).
//
// This is schema selection, not access control: it confirms where the
// worker reads and writes, not what the database role is allowed to reach.
func checkSchema(ctx context.Context, conn *pgx.Conn, want string) error {
	ctx, cancel := context.WithTimeout(ctx, schemaCheckTimeout)
	defer cancel()
	var path []string
	if err := conn.QueryRow(ctx, `SELECT current_schemas(false)::text[]`).Scan(&path); err != nil {
		return fmt.Errorf("check database schema: %w", err)
	}
	switch {
	case len(path) == 0:
		return fmt.Errorf("no schema on search_path exists; FRAY_REQUIRE_SCHEMA is %q", want)
	case len(path) != 1 || path[0] != want:
		return fmt.Errorf("search_path resolves to schemas %q, want only %q (FRAY_REQUIRE_SCHEMA)", path, want)
	}
	return nil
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
