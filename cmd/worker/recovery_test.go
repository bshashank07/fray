package main

// Crash-and-recover experiments: real worker processes, real signals, and
// real lease expiry measured by PostgreSQL's clock.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	neturl "net/url"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
	"fray/internal/testdb"
	"fray/internal/worker"
)

// crashLease is worker A's lease in the crash experiment: short enough to
// expire during the test, long enough that A still holds it, by a wide
// margin, when the harness checks it and kills A (normally milliseconds
// after the claim). The completion timeout must be shorter than the lease.
const (
	crashLease             = 2 * time.Second
	crashCompletionTimeout = 1 * time.Second
)

// A worker killed with SIGKILL right after claiming a job leaves the job
// processing under its lease. Once PostgreSQL's clock passes that lease, a
// second, normal worker reclaims the job and completes it on attempt 2 with
// exactly one effect.
func TestCrashAfterClaimRecoversOnNextAttempt(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	st := store.New(pool)

	// 1. One persisted job, submitted directly through the store.
	payload := json.RawMessage(`{"n": 1}`)
	job, created, err := st.CreateJob(opCtx(t), "crash-after-claim", payload)
	if err != nil {
		t.Fatal(err)
	}
	if !created || job.Status != store.StatusQueued || job.AttemptCount != 0 {
		t.Fatalf("new job = created %v, %s attempt %d; want a new queued job at attempt 0",
			created, job.Status, job.AttemptCount)
	}

	// 2. Worker A: fault-injection build, paused right after its claim.
	a := startWorker(t, buildWorker(t, "faultinject"), url, "worker-a", "after-claim",
		"FRAY_LEASE_DURATION="+crashLease.String(),
		"FRAY_COMPLETION_TIMEOUT="+crashCompletionTimeout.String())
	m := a.waitForMarker(t, 15*time.Second)
	if m.Point != "after-claim" || m.JobID != job.ID || m.Attempt != 1 ||
		m.WorkerID != "worker-a" || m.PID != a.cmd.Process.Pid {
		t.Fatalf("marker = %+v, want after-claim for job %d attempt 1 from worker-a pid %d",
			m, job.ID, a.cmd.Process.Pid)
	}
	a.requireSchemaVerified(t, 10*time.Second)

	// 3. The claim is committed: this separate connection sees it.
	claimed := getJob(t, st, job.ID)
	if claimed.Status != store.StatusProcessing || claimed.AttemptCount != 1 ||
		claimed.LeasedBy == nil || *claimed.LeasedBy != "worker-a" || claimed.LeaseUntil == nil {
		t.Fatalf("after claim: job = %s attempt %d leased by %v until %v; want processing attempt 1 by worker-a",
			claimed.Status, claimed.AttemptCount, claimed.LeasedBy, claimed.LeaseUntil)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 0 {
		t.Fatalf("after claim: effects = %d, want 0", n)
	}

	// 4. Record A's lease deadline, and check by PostgreSQL's clock that it is
	// A's 2s lease and still live at the moment of the kill.
	leaseDeadline := *claimed.LeaseUntil
	var exactLease, live bool
	if err := pool.QueryRow(opCtx(t),
		`SELECT lease_until - updated_at = $2 * interval '1 millisecond',
		        lease_until > now()
		   FROM jobs WHERE id = $1`,
		job.ID, crashLease.Milliseconds()).Scan(&exactLease, &live); err != nil {
		t.Fatal(err)
	}
	if !exactLease {
		t.Fatalf("lease is not worker A's %v lease", crashLease)
	}
	if !live {
		t.Fatalf("lease (until %v) already expired before the kill; the experiment did not crash a live lease holder",
			leaseDeadline)
	}

	// 5. Crash A. Only the process this test started is signalled.
	a.sigkill(t, 10*time.Second)

	// The crash changed nothing in the database.
	afterKill := getJob(t, st, job.ID)
	if afterKill.Status != store.StatusProcessing || afterKill.AttemptCount != 1 ||
		afterKill.LeasedBy == nil || *afterKill.LeasedBy != "worker-a" ||
		afterKill.LeaseUntil == nil || !afterKill.LeaseUntil.Equal(leaseDeadline) {
		t.Fatalf("after kill: job = %s attempt %d leased by %v until %v; want unchanged (processing attempt 1 by worker-a until %v)",
			afterKill.Status, afterKill.AttemptCount, afterKill.LeasedBy, afterKill.LeaseUntil, leaseDeadline)
	}
	if n := testdb.CountEffects(t, pool, job.ID); n != 0 {
		t.Fatalf("after kill: effects = %d, want 0", n)
	}

	// 6. Wait, by PostgreSQL's clock, until the lease has really expired.
	expiredAt := waitForLeaseExpiry(t, pool, job.ID, leaseDeadline, crashLease+15*time.Second)

	// 7. Worker B: a normal build with no fault injection.
	b := startWorker(t, buildWorker(t, ""), url, "worker-b", "")
	waitForStatus(t, pool, job.ID, store.StatusCompleted, b)
	b.requireSchemaVerified(t, 10*time.Second)

	// 8. Recovered on attempt 2, by worker B, with exactly one effect.
	done := getJob(t, st, job.ID)
	if done.Status != store.StatusCompleted || done.AttemptCount != 2 ||
		done.LeasedBy != nil || done.LeaseUntil != nil {
		t.Fatalf("final job = %s attempt %d leased by %v until %v; want completed attempt 2 with no lease",
			done.Status, done.AttemptCount, done.LeasedBy, done.LeaseUntil)
	}
	want, err := worker.Process(payload)
	if err != nil {
		t.Fatal(err)
	}
	if results := effectResults(t, pool, job.ID); len(results) != 1 || results[0] != want {
		t.Fatalf("effects = %q, want exactly one effect %q", results, want)
	}
	// The database already shows the completion, but B's log line may still
	// be in the pipe, so wait for it with a deadline. A was reaped before B
	// started, so B is the only worker that could have completed the job.
	completedBy := fmt.Sprintf(`msg="job completed" worker=worker-b job=%d attempt=2`, job.ID)
	b.waitForLine(t, 10*time.Second, fmt.Sprintf("completing job %d on attempt 2", job.ID),
		func(line string) bool { return strings.Contains(line, completedBy) })
	if err := b.stop(t); err != nil {
		t.Errorf("worker B exit after SIGTERM: %v\n%s", err, b.output())
	}
	// B has exited, so its output is complete.
	if b.sawMarker() {
		t.Fatalf("normal worker B emitted a fault marker:\n%s", b.output())
	}

	t.Logf("job %d: claimed by worker-a (pid %d) on attempt 1, lease until %s",
		job.ID, m.PID, leaseDeadline.Format(time.RFC3339Nano))
	t.Logf("worker-a killed by SIGKILL; lease seen expired at database time %s",
		expiredAt.Format(time.RFC3339Nano))
	t.Logf("worker-b completed job %d on attempt 2; effects = 1", job.ID)
}

// A worker refuses to start, before migrating or claiming anything, when
// its connection's effective search path is not exactly the schema it was
// told to require. The job in the real test schema is left untouched.
func TestWorkerRefusesUnexpectedSchema(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	job := createJob(t, pool, "k1")
	schema := schemaOf(t, url)

	for _, c := range []struct {
		name, searchPath, require, wantErr string
		path                               []string // the effective path the URL must really give
	}{
		{"different schema", schema, schema + "_other", `want only`, []string{schema}},
		{"missing schema", schema + "_missing", schema + "_missing", `no schema on search_path exists`, []string{}},
		// The required schema resolves first, so current_schema() matches,
		// but public is also searched for any name the schema lacks.
		{"public also on path", schema + ", public", schema, `want only`, []string{schema, "public"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			workerURL := withSearchPath(t, url, c.searchPath)
			// Preflight: the URL really produces the path under test, so the
			// refusal below is not vacuous.
			if got := effectivePath(t, workerURL); !slices.Equal(got, c.path) {
				t.Fatalf("effective search path = %q, want %q; test setup is wrong", got, c.path)
			}
			w := launchWorker(t, buildWorker(t, ""), workerURL, c.require, "guarded-worker", "")
			select {
			case <-w.done:
			case <-time.After(15 * time.Second):
				t.Fatalf("worker kept running with the wrong schema:\n%s", w.output())
			}
			var exitErr *exec.ExitError
			if !errors.As(w.waitErr, &exitErr) || exitErr.ExitCode() != 1 {
				t.Fatalf("worker exit = %v, want exit status 1\n%s", w.waitErr, w.output())
			}
			if !strings.Contains(w.output(), c.wantErr) {
				t.Errorf("output does not explain the refusal (want %q):\n%s", c.wantErr, w.output())
			}
			got := getJob(t, store.New(pool), job)
			if got.Status != store.StatusQueued || got.AttemptCount != 0 {
				t.Errorf("job = %s attempt %d, want untouched (queued, attempt 0)", got.Status, got.AttemptCount)
			}
		})
	}
}

// The schema check runs on every new connection, not just the first. After
// the pool's first connection passes, the test schema is renamed away, so a
// replacement connection's search_path no longer resolves to it. The pool
// must refuse that connection.
func TestSchemaGuardChecksEveryNewConnection(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	schema := schemaOf(t, url)

	guarded, err := openPool(opCtx(t), url, schema)
	if err != nil {
		t.Fatalf("open pool with the correct schema: %v", err)
	}
	t.Cleanup(guarded.Close)                // runs before the test schema is dropped
	first, err := guarded.Acquire(opCtx(t)) // already checked by openPool's ping
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Release)

	moved := pgx.Identifier{schema + "_moved"}.Sanitize()
	original := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(opCtx(t), "ALTER SCHEMA "+original+" RENAME TO "+moved); err != nil {
		t.Fatal(err)
	}
	// Registered last, so it runs first: the schema has its own name again
	// before the pool is closed and testdb drops it.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), dbOpTimeout)
		defer cancel()
		if _, err := pool.Exec(c, "ALTER SCHEMA "+moved+" RENAME TO "+original); err != nil {
			t.Errorf("rename schema back: %v", err)
		}
	})

	// first is still held, so this needs a new connection.
	second, err := guarded.Acquire(opCtx(t))
	if err == nil {
		second.Release()
		t.Fatal("pool handed out a new connection whose search_path no longer resolves to the required schema")
	}
	if !strings.Contains(err.Error(), "no schema on search_path exists") {
		t.Fatalf("acquire error = %v, want the schema check's refusal", err)
	}
}

// withSearchPath returns rawURL with its search_path replaced.
func withSearchPath(t *testing.T, rawURL, searchPath string) string {
	t.Helper()
	u, err := neturl.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", searchPath)
	// pgx does not decode "+" as a space in query values, so encode spaces
	// as %20 rather than Encode's "+".
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String()
}

// effectivePath returns current_schemas(false) for a fresh connection made
// with rawURL: the existing schemas its unqualified SQL can resolve to.
func effectivePath(t *testing.T, rawURL string) []string {
	t.Helper()
	conn, err := pgx.Connect(opCtx(t), rawURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(opCtx(t))
	var path []string
	if err := conn.QueryRow(opCtx(t), `SELECT current_schemas(false)::text[]`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	return path
}

func getJob(t *testing.T, st *store.Store, id int64) store.Job {
	t.Helper()
	job, err := st.GetJob(opCtx(t), id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// effectResults returns the results of every effect recorded for the job.
func effectResults(t *testing.T, pool *pgxpool.Pool, id int64) []string {
	t.Helper()
	rows, err := pool.Query(opCtx(t), `SELECT result FROM job_effects WHERE job_id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
	results, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return results
}

// waitForLeaseExpiry polls, for at most timeout, until the job's lease has
// expired by the same test the claim query uses (lease_until < now(), on
// PostgreSQL's clock), and returns the database time at which that was
// seen. It fails if the job stops being processing under the recorded lease
// in the meantime, since then something other than expiry changed it.
func waitForLeaseExpiry(t *testing.T, pool *pgxpool.Pool, id int64, lease time.Time, timeout time.Duration) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for {
		var (
			until, dbNow time.Time
			expired      bool
		)
		err := pool.QueryRow(ctx,
			`SELECT lease_until, lease_until < now(), now()
			   FROM jobs WHERE id = $1 AND status = 'processing'`, id).Scan(&until, &expired, &dbNow)
		switch {
		case ctx.Err() != nil:
			t.Fatalf("lease (until %v) not expired by PostgreSQL's clock within %v", lease, timeout)
		case err != nil:
			t.Fatalf("read lease of job %d: %v", id, err)
		case !until.Equal(lease):
			t.Fatalf("lease changed from %v to %v while waiting for it to expire", lease, until)
		case expired:
			return dbNow
		}
		select {
		case <-ctx.Done():
			t.Fatalf("lease (until %v) not expired by PostgreSQL's clock within %v", lease, timeout)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
