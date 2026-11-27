package main

// These tests build the real worker binary, with and without the faultinject
// build tag, and run it as a separate process. They check both sides of the
// build boundary: a normal build ignores FRAY_FAULT_POINT entirely, and only
// a tagged build pauses at a fault point.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"fray/internal/store"
	"fray/internal/testdb"
)

// dbOpTimeout bounds each single database operation made by these tests, so
// a blocked query fails the test instead of hanging it.
const dbOpTimeout = 10 * time.Second

// opCtx returns a context for one bounded database operation.
func opCtx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), dbOpTimeout)
	t.Cleanup(cancel)
	return c
}

// binDir holds the binaries built for this test run; removed in TestMain.
var binDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "fray-worker-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "create bin dir:", err)
		os.Exit(1)
	}
	binDir = dir
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

var (
	buildMu    sync.Mutex
	builtPaths = map[string]string{}
)

// buildWorker builds this package into binDir, once per tag set.
func buildWorker(t *testing.T, tags string) string {
	t.Helper()
	buildMu.Lock()
	defer buildMu.Unlock()
	if p, ok := builtPaths[tags]; ok {
		return p
	}
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	if _, err := os.Stat(goBin); err != nil {
		if goBin, err = exec.LookPath("go"); err != nil {
			t.Skip("go toolchain not found; skipping binary build test")
		}
	}
	out := filepath.Join(binDir, "worker-"+strings.NewReplacer(",", "-", " ", "-").Replace(tags+"none"))
	args := []string{"build", "-o", out}
	if tags != "" {
		args = append(args, "-tags", tags)
	}
	cmd := exec.Command(goBin, append(args, ".")...)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %v: %v\n%s", args, err, b)
	}
	builtPaths[tags] = out
	return out
}

// The fault-injection code is not compiled into a normal build at all. The
// tagged build is checked too, so the test would notice if the strings moved.
func TestFaultCodeOnlyInTaggedBuild(t *testing.T) {
	markers := []string{"FRAY_FAULT_POINT", `"fray_fault"`}
	for _, c := range []struct {
		tags string
		want bool
	}{{"", false}, {"faultinject", true}} {
		b, err := os.ReadFile(buildWorker(t, c.tags))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range markers {
			if got := bytes.Contains(b, []byte(m)); got != c.want {
				t.Errorf("build tags=%q: contains %s = %v, want %v", c.tags, m, got, c.want)
			}
		}
	}
}

// A tagged build refuses an unknown fault point instead of running without
// it. This fails before connecting to the database.
func TestTaggedWorkerRejectsUnknownFaultPoint(t *testing.T) {
	cmd := exec.Command(buildWorker(t, "faultinject"))
	cmd.Env = []string{
		"DATABASE_URL=postgres://unused@127.0.0.1:1/unused",
		"FRAY_FAULT_POINT=after-clam",
	}
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("err = %v, want exit status 1\n%s", err, out)
	}
	if !bytes.Contains(out, []byte(`unknown FRAY_FAULT_POINT`)) {
		t.Errorf("output does not explain the error:\n%s", out)
	}
}

// A normal build with FRAY_FAULT_POINT set processes the job as usual and
// never emits a fault marker.
func TestNormalWorkerIgnoresFaultPoint(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	job := createJob(t, pool, "k1")

	w := startWorker(t, buildWorker(t, ""), url, "normal-worker", "after-claim")
	waitForStatus(t, pool, job, store.StatusCompleted, w)

	if err := w.stop(t); err != nil {
		t.Errorf("worker exit: %v\n%s", err, w.output())
	}
	if w.sawMarker() {
		t.Errorf("normal build emitted a fault marker:\n%s", w.output())
	}
	if n := testdb.CountEffects(t, pool, job); n != 1 {
		t.Errorf("effects = %d, want 1", n)
	}
}

// A tagged build without FRAY_FAULT_POINT behaves like a normal worker.
func TestTaggedWorkerWithoutFaultPointRunsNormally(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	job := createJob(t, pool, "k1")

	w := startWorker(t, buildWorker(t, "faultinject"), url, "tagged-worker", "")
	waitForStatus(t, pool, job, store.StatusCompleted, w)
	if err := w.stop(t); err != nil {
		t.Errorf("worker exit: %v\n%s", err, w.output())
	}
	if w.sawMarker() {
		t.Errorf("emitted a fault marker with no fault point:\n%s", w.output())
	}
}

// A tagged build with FRAY_FAULT_POINT=after-claim emits a marker naming the
// job and attempt once the claim is committed, then pauses: the job stays
// processing with no effect. Stopping it there leaves the job unprocessed,
// ready for recovery.
func TestTaggedWorkerPausesAfterClaim(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	job := createJob(t, pool, "k1")

	w := startWorker(t, buildWorker(t, "faultinject"), url, "faulty-worker", "after-claim")
	m := w.waitForMarker(t, 15*time.Second)

	if m.Point != "after-claim" || m.JobID != job || m.Attempt != 1 ||
		m.WorkerID != "faulty-worker" || m.PID != w.cmd.Process.Pid {
		t.Fatalf("marker = %+v, want after-claim for job %d attempt 1 from faulty-worker pid %d",
			m, job, w.cmd.Process.Pid)
	}
	assertPaused := func(when string) {
		t.Helper()
		got, err := store.New(pool).GetJob(opCtx(t), job)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.StatusProcessing || got.AttemptCount != 1 ||
			got.LeasedBy == nil || *got.LeasedBy != "faulty-worker" {
			t.Errorf("%s: job = %s attempt %d leased by %v, want processing attempt 1 by faulty-worker",
				when, got.Status, got.AttemptCount, got.LeasedBy)
		}
		if n := testdb.CountEffects(t, pool, job); n != 0 {
			t.Errorf("%s: effects = %d, want 0", when, n)
		}
	}
	assertPaused("at marker")

	if err := w.stop(t); err != nil {
		t.Errorf("worker exit after SIGTERM: %v\n%s", err, w.output())
	}
	assertPaused("after the paused worker stopped")
}

func createJob(t *testing.T, pool *pgxpool.Pool, key string) int64 {
	t.Helper()
	job, _, err := store.New(pool).CreateJob(opCtx(t), key, json.RawMessage(`{"n": 1}`))
	if err != nil {
		t.Fatal(err)
	}
	return job.ID
}

// waitForStatus waits up to 30s, including time spent inside queries, for
// the job to reach want. Workers never exit on their own, so if w exits
// first the wait stops at once and the failure reports how it exited.
func waitForStatus(t *testing.T, pool *pgxpool.Pool, id int64, want store.Status, w *workerProc) {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	go func() {
		select {
		case <-w.done:
			cancel()
		case <-c.Done():
		}
	}()
	if err := pollStatus(c, pool, id, want); err != nil {
		select {
		case <-w.done:
			t.Fatalf("worker exited unexpectedly (%v) before job %d was %s\nworker output:\n%s",
				w.waitErr, id, want, w.output())
		default:
		}
		t.Fatalf("%v\nworker output:\n%s", err, w.output())
	}
}

// pollStatus polls until the job has status want or ctx ends. Every query
// runs under ctx, so a query blocked in the database is cancelled at the
// deadline rather than holding the caller past it.
func pollStatus(ctx context.Context, pool *pgxpool.Pool, id int64, want store.Status) error {
	last := store.Status("unknown")
	for {
		job, err := store.New(pool).GetJob(ctx, id)
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("timed out waiting for job %d to be %s (last seen: %s): %w", id, want, last, ctx.Err())
		case err != nil:
			return fmt.Errorf("get job %d: %w", id, err)
		case job.Status == want:
			return nil
		}
		last = job.Status
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for job %d to be %s (last seen: %s): %w", id, want, last, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// markerLine is the JSON fault marker (see fault_on.go).
type markerLine struct {
	Point    string `json:"fray_fault"`
	JobID    int64  `json:"job_id"`
	Attempt  int    `json:"attempt"`
	WorkerID string `json:"worker_id"`
	PID      int    `json:"pid"`
}

// workerProc is a worker process owned by one test. Its stderr is drained
// for the whole life of the process; one goroutine owns cmd.Wait.
type workerProc struct {
	cmd     *exec.Cmd
	schema  string // the schema the worker was told to require
	markers chan markerLine
	done    chan struct{} // closed after cmd.Wait returns
	waitErr error

	scanFailed chan struct{} // closed if reading stderr fails

	mu      sync.Mutex
	lines   []string
	saw     bool
	scanErr error
}

// startWorker starts bin as a worker connected with url, which must come from
// testdb.NewWithURL. The worker is told to require the URL's schema
// (FRAY_REQUIRE_SCHEMA), so it checks current_schema() itself and exits
// before migrating or claiming anything if it would use another schema. env
// adds or overrides settings (for duplicate keys, the last value wins).
func startWorker(t *testing.T, bin, url, id, faultPoint string, env ...string) *workerProc {
	t.Helper()
	return launchWorker(t, bin, url, schemaOf(t, url), id, faultPoint, env...)
}

// launchWorker is startWorker with the required schema given explicitly, for
// tests that hand the worker a URL it must refuse.
func launchWorker(t *testing.T, bin, url, schema, id, faultPoint string, env ...string) *workerProc {
	t.Helper()
	cmd := exec.Command(bin)
	// An explicit environment: nothing is inherited from the test process.
	cmd.Env = append([]string{
		"DATABASE_URL=" + url,
		"FRAY_REQUIRE_SCHEMA=" + schema,
		"FRAY_WORKER_ID=" + id,
		"FRAY_LEASE_DURATION=5m",
		"FRAY_POLL_INTERVAL=50ms",
		"FRAY_COMPLETION_TIMEOUT=5s",
		"FRAY_FAULT_POINT=" + faultPoint,
	}, env...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w := newWorkerProc(cmd)
	w.schema = schema

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		w.drain(stderr)
	}()
	go func() {
		<-drained // all reads finish before Wait, as os/exec requires
		w.waitErr = cmd.Wait()
		close(w.done)
	}()

	// Stop and reap the process before earlier cleanups (such as dropping
	// the test schema) run.
	t.Cleanup(func() {
		w.kill()
		if err := w.scanError(); err != nil {
			t.Errorf("reading worker stderr failed: %v", err)
		}
	})
	return w
}

// schemaOf returns the search_path schema of a testdb.NewWithURL URL.
func schemaOf(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse worker URL: %v", err)
	}
	s := u.Query().Get("search_path")
	if !strings.HasPrefix(s, "fray_test_") || strings.ContainsAny(s, ", ") {
		t.Fatalf("worker URL must select exactly one test schema (from testdb.NewWithURL), got search_path %q", s)
	}
	return s
}

func newWorkerProc(cmd *exec.Cmd) *workerProc {
	return &workerProc{
		cmd:        cmd,
		markers:    make(chan markerLine, 1),
		done:       make(chan struct{}),
		scanFailed: make(chan struct{}),
	}
}

// drain reads the worker's stderr line by line, recording output and fault
// markers. If scanning fails (for example, a line longer than 1 MiB), the
// error is recorded and signalled, and the rest of the stream is still read
// and discarded, so the child never blocks on a full pipe and cmd.Wait can
// complete.
func (w *workerProc) drain(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		w.mu.Lock()
		w.lines = append(w.lines, line)
		w.mu.Unlock()
		var m markerLine
		if strings.HasPrefix(line, `{"fray_fault"`) && json.Unmarshal([]byte(line), &m) == nil {
			w.mu.Lock()
			w.saw = true
			w.mu.Unlock()
			select {
			case w.markers <- m:
			default:
			}
		}
	}
	if err := sc.Err(); err != nil {
		w.mu.Lock()
		w.scanErr = err
		w.mu.Unlock()
		close(w.scanFailed)
		io.Copy(io.Discard, r)
	}
}

func (w *workerProc) scanError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.scanErr
}

func (w *workerProc) waitForMarker(t *testing.T, timeout time.Duration) markerLine {
	t.Helper()
	select {
	case m := <-w.markers:
		return m
	case <-w.scanFailed:
		t.Fatalf("reading worker stderr failed before a fault marker: %v\n%s", w.scanError(), w.output())
	case <-w.done:
		t.Fatalf("worker exited before reaching the fault point: %v\n%s", w.waitErr, w.output())
	case <-time.After(timeout):
		t.Fatalf("no fault marker within %v\n%s", timeout, w.output())
	}
	return markerLine{}
}

// stop sends SIGTERM and waits for a clean exit; it returns the exit error.
func (w *workerProc) stop(t *testing.T) error {
	t.Helper()
	if err := w.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-w.done:
		return w.waitErr
	case <-time.After(10 * time.Second):
		w.kill()
		return errors.New("worker did not exit within 10s of SIGTERM")
	}
}

// sigkill sends SIGKILL to this harness-started worker, waits up to timeout
// for it to be reaped, and fails the test unless the process was ended by
// that signal. A worker that had already exited is a failure too: the
// experiment would not be testing a crash.
func (w *workerProc) sigkill(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-w.done:
		t.Fatalf("worker exited before it could be killed: %v\n%s", w.waitErr, w.output())
	default:
	}
	if err := w.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("send SIGKILL to pid %d: %v", w.cmd.Process.Pid, err)
	}
	select {
	case <-w.done:
	case <-time.After(timeout):
		t.Fatalf("pid %d not reaped within %v of SIGKILL", w.cmd.Process.Pid, timeout)
	}
	var exitErr *exec.ExitError
	if !errors.As(w.waitErr, &exitErr) {
		t.Fatalf("worker exit = %v, want termination by SIGKILL", w.waitErr)
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("worker exit = %v, want termination by SIGKILL", w.waitErr)
	}
}

// requireSchemaVerified waits, up to timeout, for the worker's log line
// saying its first connection passed the FRAY_REQUIRE_SCHEMA check for the
// test schema. The worker writes it before migrating or claiming anything.
func (w *workerProc) requireSchemaVerified(t *testing.T, timeout time.Duration) {
	t.Helper()
	want := ` msg="database schema verified" schema=` + w.schema
	w.waitForLine(t, timeout, "schema verification for "+w.schema,
		func(line string) bool { return strings.HasSuffix(line, want) })
}

// waitForLine waits, up to timeout, until the worker's stderr has a line for
// which match is true. Output reaches the harness through a pipe and a
// reader goroutine, so a line can arrive after the database already shows
// the work it describes; polling with a deadline avoids that race. Once the
// worker has exited, its output is complete and is checked one last time.
func (w *workerProc) waitForLine(t *testing.T, timeout time.Duration, what string, match func(string) bool) {
	t.Helper()
	has := func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, line := range w.lines {
			if match(line) {
				return true
			}
		}
		return false
	}
	deadline := time.After(timeout)
	for !has() {
		select {
		case <-w.done:
			if has() {
				return
			}
			t.Fatalf("worker exited (%v) without logging %s:\n%s", w.waitErr, what, w.output())
		case <-w.scanFailed:
			t.Fatalf("reading worker stderr failed before %s was logged: %v\n%s", what, w.scanError(), w.output())
		case <-deadline:
			t.Fatalf("worker did not log %s within %v:\n%s", what, timeout, w.output())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// kill ends the process if it is still running and waits for it.
func (w *workerProc) kill() {
	select {
	case <-w.done:
		return
	default:
	}
	w.cmd.Process.Kill()
	<-w.done
}

func (w *workerProc) sawMarker() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.saw
}

func (w *workerProc) output() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.lines, "\n")
}

// Regression: a query blocked inside PostgreSQL must not hold the status
// poll past its deadline. Another transaction holds an ACCESS EXCLUSIVE lock
// on jobs, so every SELECT blocks; the poll must still return promptly with a
// timeout error.
func TestPollStatusRespectsDeadlineWhileQueryBlocked(t *testing.T) {
	pool := testdb.New(t)
	t.Parallel()
	job := createJob(t, pool, "k1")

	locker, err := pool.Begin(opCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), dbOpTimeout)
		defer cancel()
		locker.Rollback(c)
	}()
	if _, err := locker.Exec(opCtx(t), `LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}

	pollCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- pollStatus(pollCtx, pool, job, store.StatusCompleted) }()

	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pollStatus = %v, want a deadline error", err)
		}
	case <-time.After(dbOpTimeout):
		t.Fatalf("pollStatus still blocked %v after its 300ms deadline", dbOpTimeout)
	}
}

// Regression: if scanning stderr fails, the failure is recorded and
// signalled instead of looking like a missing marker, and the rest of the
// stream is still consumed so the child process cannot block on a full pipe.
func TestDrainReportsScannerErrorAndKeepsReading(t *testing.T) {
	tooLong := strings.Repeat("x", 2<<20) // longer than the 1 MiB line limit
	r := strings.NewReader("first line\n" + tooLong + "\n" + `{"fray_fault":"after-claim"}` + "\n")
	w := newWorkerProc(nil)

	w.drain(r)

	if !errors.Is(w.scanError(), bufio.ErrTooLong) {
		t.Errorf("scanError = %v, want bufio.ErrTooLong", w.scanError())
	}
	select {
	case <-w.scanFailed:
	default:
		t.Error("scanFailed was not signalled")
	}
	if r.Len() != 0 {
		t.Errorf("%d bytes left unread after a scan error; the child could block", r.Len())
	}
	if got := w.output(); got != "first line" {
		t.Errorf("output before the error = %q, want %q", got, "first line")
	}
}

// Regression: if the tagged worker cannot write its fault marker, it exits
// with status 3 instead of pausing unannounced. Its stderr here is a
// read-only file, so every write fails.
func TestTaggedWorkerExitsWhenMarkerCannotBeWritten(t *testing.T) {
	pool, url := testdb.NewWithURL(t)
	t.Parallel()
	job := createJob(t, pool, "k1")

	readOnly, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	cmd := exec.Command(buildWorker(t, "faultinject"))
	cmd.Env = []string{
		"DATABASE_URL=" + url,
		"FRAY_REQUIRE_SCHEMA=" + schemaOf(t, url),
		"FRAY_WORKER_ID=mute-worker",
		"FRAY_LEASE_DURATION=5m",
		"FRAY_POLL_INTERVAL=50ms",
		"FRAY_COMPLETION_TIMEOUT=5s",
		"FRAY_FAULT_POINT=after-claim",
	}
	cmd.Stderr = readOnly
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Same ownership pattern as startWorker: one goroutine calls Wait, stores
	// the result once and closes done, which both the assertion and the
	// cleanup observe. (stderr is a file, not a pipe, so there is nothing to
	// drain first.)
	w := newWorkerProc(cmd)
	go func() {
		w.waitErr = cmd.Wait()
		close(w.done)
	}()
	t.Cleanup(w.kill)

	select {
	case <-w.done:
		var exitErr *exec.ExitError
		if !errors.As(w.waitErr, &exitErr) || exitErr.ExitCode() != 3 {
			t.Fatalf("worker exit = %v, want exit status 3", w.waitErr)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("worker paused without writing its marker instead of exiting")
	}

	got, err := store.New(pool).GetJob(opCtx(t), job)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusProcessing || got.AttemptCount != 1 {
		t.Errorf("job = %s attempt %d, want processing attempt 1 (claimed, then abandoned)", got.Status, got.AttemptCount)
	}
	if n := testdb.CountEffects(t, pool, job); n != 0 {
		t.Errorf("effects = %d, want 0", n)
	}
}
