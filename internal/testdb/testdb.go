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
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
)

// opTimeout bounds every database operation this package makes (setup,
// migration, helper queries and teardown), so a blocked query fails the test
// instead of hanging it.
const opTimeout = 30 * time.Second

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
// returns a pool whose connections default to that schema (search_path). The
// schema is
// dropped when the test ends, so tests can run in parallel without sharing
// state.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, _ := newSchema(t)
	return pool
}

// NewWithURL is New, plus a connection URL for other processes (such as a
// worker started by an experiment) whose search_path selects the same schema,
// so their unqualified SQL (all of Fray's SQL) uses the test's tables. Before
// returning, it connects with that URL and checks that current_schema() is
// the test schema.
//
// search_path is schema selection, not a security boundary: the same
// database role can still reach other schemas with qualified names.
func NewWithURL(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	pool, schema := newSchema(t)

	u, err := url.Parse(os.Getenv(EnvVar))
	if err != nil || u.Scheme == "" {
		t.Fatalf("%s must be a postgres:// URL to build a subprocess URL", EnvVar)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	childURL := u.String()

	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, childURL)
	if err != nil {
		t.Fatalf("connect with subprocess URL: %v", err)
	}
	defer conn.Close(ctx)
	var current string
	if err := conn.QueryRow(ctx, `SELECT current_schema()`).Scan(&current); err != nil {
		t.Fatalf("check subprocess schema: %v", err)
	}
	if current != schema {
		t.Fatalf("subprocess URL resolves to schema %q, want %q", current, schema)
	}
	return pool, childURL
}

func newSchema(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv(EnvVar)
	if url == "" {
		t.Skipf("%s is not set; skipping integration test", EnvVar)
	}
	// Setup (connect, create schema, migrate) shares one deadline.
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatalf("generate schema name: %v", err)
	}
	schema := "fray_test_" + hex.EncodeToString(suffix)

	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), opTimeout)
		defer cancel()
		admin.Close(c)
	})

	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	// Registered after admin's Close, so it runs before it (LIFO).
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), opTimeout)
		defer cancel()
		if _, err := admin.Exec(c, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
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
	return pool, schema
}

// ExpireLease moves a job's lease into the past, simulating a worker that
// stalled or crashed, without any sleeping.
func ExpireLease(t testing.TB, pool *pgxpool.Pool, jobID int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	tag, err := pool.Exec(ctx,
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
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM job_effects WHERE job_id = $1`, jobID).Scan(&n); err != nil {
		t.Fatalf("count effects: %v", err)
	}
	return n
}
