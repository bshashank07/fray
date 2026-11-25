// Package testdb gives each integration test its own isolated, migrated
// PostgreSQL schema.
//
// Tests run against the database in FRAY_TEST_DATABASE_URL. If it is unset,
// they are skipped (go test -v shows the reason).
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
)

// EnvVar names the environment variable holding the test database URL.
const EnvVar = "FRAY_TEST_DATABASE_URL"

// Require skips t if no test database is configured. Use it in parent tests
// whose subtests call New, so the parent is not reported as passing when
// every subtest was skipped.
func Require(t testing.TB) {
	t.Helper()
	if os.Getenv(EnvVar) == "" {
		t.Skipf("%s is not set; skipping integration test", EnvVar)
	}
}

// New creates a uniquely named schema, applies the Fray schema to it, and
// returns a pool whose connections use only that schema. The schema is
// dropped when the test ends, so tests can run in parallel without sharing
// state.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv(EnvVar)
	if url == "" {
		t.Skipf("%s is not set; skipping integration test", EnvVar)
	}
	ctx := context.Background()

	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatalf("generate schema name: %v", err)
	}
	schema := "fray_test_" + hex.EncodeToString(suffix)

	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })

	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	// Registered after admin's Close, so it runs before it (LIFO).
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})

	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}

// ExpireLease moves a job's lease into the past, simulating a worker that
// stalled or crashed, without any sleeping.
func ExpireLease(t testing.TB, pool *pgxpool.Pool, jobID int64) {
	t.Helper()
	tag, err := pool.Exec(context.Background(),
		`UPDATE jobs SET lease_until = now() - interval '1 second'
		 WHERE id = $1 AND status = 'processing'`, jobID)
	if err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("expire lease: job %d is not processing", jobID)
	}
}

// CountEffects returns how many effects are recorded for jobID.
func CountEffects(t testing.TB, pool *pgxpool.Pool, jobID int64) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM job_effects WHERE job_id = $1`, jobID).Scan(&n); err != nil {
		t.Fatalf("count effects: %v", err)
	}
	return n
}
