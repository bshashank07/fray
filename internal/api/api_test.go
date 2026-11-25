package api_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fray/internal/api"
	"fray/internal/store"
	"fray/internal/testdb"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	t.Parallel()
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(api.New(store.New(pool), log))
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, method, url, body string) (int, http.Header, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var decoded map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
		t.Fatalf("%s %s: decode response: %v", method, url, err)
	}
	return resp.StatusCode, resp.Header, decoded
}

func TestHealth(t *testing.T) {
	srv := newServer(t)
	status, _, body := do(t, "GET", srv.URL+"/health", "")
	if status != http.StatusOK || body["status"] != "ok" {
		t.Errorf("GET /health = %d %v", status, body)
	}
}

func TestCreateAndGetJob(t *testing.T) {
	srv := newServer(t)

	status, hdr, created := do(t, "POST", srv.URL+"/jobs",
		`{"idempotency_key": "order-1", "payload": {"amount": 5}}`)
	if status != http.StatusCreated {
		t.Fatalf("POST /jobs = %d %v, want 201", status, created)
	}
	if created["status"] != "queued" || created["idempotency_key"] != "order-1" {
		t.Errorf("created job = %v", created)
	}
	loc := hdr.Get("Location")
	if loc == "" {
		t.Fatal("missing Location header")
	}

	status, _, got := do(t, "GET", srv.URL+loc, "")
	if status != http.StatusOK {
		t.Fatalf("GET %s = %d %v", loc, status, got)
	}
	if got["id"] != created["id"] || got["status"] != "queued" {
		t.Errorf("GET %s = %v, want job %v", loc, got, created["id"])
	}
	if p, _ := got["payload"].(map[string]any); p["amount"] != float64(5) {
		t.Errorf("payload = %v, want amount 5", got["payload"])
	}
}

func TestCreateJobIdempotency(t *testing.T) {
	srv := newServer(t)
	_, _, first := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "k", "payload": {"a": 1}}`)

	status, _, again := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "k", "payload": {"a": 1}}`)
	if status != http.StatusOK || again["id"] != first["id"] {
		t.Errorf("repeat POST = %d %v, want 200 with job %v", status, again, first["id"])
	}

	status, _, conflict := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "k", "payload": {"a": 2}}`)
	if status != http.StatusConflict {
		t.Errorf("POST with different payload = %d %v, want 409", status, conflict)
	}
}

// Keys are trimmed of leading and trailing Unicode whitespace before use, so
// "k" and " k " are the same key. Interior control characters are rejected.
func TestCreateJobTrimsIdempotencyKey(t *testing.T) {
	srv := newServer(t)
	_, _, first := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "k"}`)
	status, _, again := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": " \tk\n "}`)
	if status != http.StatusOK || again["id"] != first["id"] || again["idempotency_key"] != "k" {
		t.Errorf("POST with padded key = %d %v, want 200 with job %v and key \"k\"", status, again, first["id"])
	}
	if status, _, resp := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "a\tb"}`); status != http.StatusBadRequest {
		t.Errorf("POST with interior tab = %d %v, want 400", status, resp)
	}
}

func TestCreateJobDefaultsPayload(t *testing.T) {
	srv := newServer(t)
	status, _, job := do(t, "POST", srv.URL+"/jobs", `{"idempotency_key": "k"}`)
	if status != http.StatusCreated {
		t.Fatalf("POST = %d %v", status, job)
	}
	if p, ok := job["payload"].(map[string]any); !ok || len(p) != 0 {
		t.Errorf("payload = %v, want {}", job["payload"])
	}
}

func TestCreateJobRejectsBadRequests(t *testing.T) {
	srv := newServer(t)
	const valid = `{"idempotency_key": "k"}`
	cases := map[string]struct {
		body   string
		status int
	}{
		"empty body":         {``, http.StatusBadRequest},
		"not JSON":           {`nope`, http.StatusBadRequest},
		"truncated":          {`{"idempotency_key": "k"`, http.StatusBadRequest},
		"array":              {`[]`, http.StatusBadRequest},
		"wrong key type":     {`{"idempotency_key": 5}`, http.StatusBadRequest},
		"missing key":        {`{"payload": {}}`, http.StatusBadRequest},
		"blank key":          {`{"idempotency_key": "   "}`, http.StatusBadRequest},
		"key too long":       {`{"idempotency_key": "` + strings.Repeat("x", 256) + `"}`, http.StatusBadRequest},
		"unknown field":      {`{"idempotencyKey": "k"}`, http.StatusBadRequest},
		"invalid payload":    {`{"idempotency_key": "k", "payload": {bad}}`, http.StatusBadRequest},
		"trailing ]":         {valid + `]`, http.StatusBadRequest},
		"trailing }":         {valid + `}`, http.StatusBadRequest},
		"trailing ,":         {valid + `,`, http.StatusBadRequest},
		"trailing garbage":   {valid + ` x`, http.StatusBadRequest},
		"two objects":        {valid + ` {}`, http.StatusBadRequest},
		"object then number": {valid + ` 1`, http.StatusBadRequest},
		"oversized body":     {`{"idempotency_key": "k", "payload": "` + strings.Repeat("x", 1<<20) + `"}`, http.StatusRequestEntityTooLarge},
		"oversized trailing": {valid + strings.Repeat(" ", 1<<20) + `x`, http.StatusRequestEntityTooLarge},
		// The body is decoded as it streams in, so a syntax error inside the
		// first 1 MiB is reported as 400 even if the body is larger.
		"malformed then oversized": {`{bad` + strings.Repeat(" ", 2<<20), http.StatusBadRequest},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			status, _, resp := do(t, "POST", srv.URL+"/jobs", c.body)
			if status != c.status {
				t.Errorf("POST %.60q = %d %v, want %d", c.body, status, resp, c.status)
			}
			msg, _ := resp["error"].(string)
			if msg == "" || strings.Contains(msg, "createJobRequest") || strings.Contains(msg, "json:") {
				t.Errorf("error message %q is empty or exposes Go internals", msg)
			}
		})
	}

	// Trailing whitespace after the object is fine.
	if status, _, resp := do(t, "POST", srv.URL+"/jobs", valid+" \n\t "); status != http.StatusCreated {
		t.Errorf("POST with trailing whitespace = %d %v, want 201", status, resp)
	}
}

func TestGetJobErrors(t *testing.T) {
	srv := newServer(t)
	if status, _, _ := do(t, "GET", srv.URL+"/jobs/999", ""); status != http.StatusNotFound {
		t.Errorf("GET missing job = %d, want 404", status)
	}
	for _, id := range []string{"abc", "0", "-1"} {
		if status, _, _ := do(t, "GET", srv.URL+"/jobs/"+id, ""); status != http.StatusBadRequest {
			t.Errorf("GET /jobs/%s = %d, want 400", id, status)
		}
	}
}

// Values PostgreSQL cannot store get a safe 400, never a 500.
func TestCreateJobRejectsUnstorableValues(t *testing.T) {
	srv := newServer(t)
	cases := map[string]string{
		"NUL in key":          `{"idempotency_key": "a\u0000b"}`,
		"control char in key": `{"idempotency_key": "a\nb"}`,
		"\\u0000 in payload":  `{"idempotency_key": "k1", "payload": {"s": "\u0000"}}`,
		"lone surrogate":      `{"idempotency_key": "k2", "payload": {"s": "\ud800"}}`,
		"number out of range": `{"idempotency_key": "k3", "payload": {"n": 1e200000}}`,
		"nesting beyond Go's decoder limit": `{"idempotency_key": "k4", "payload": ` +
			strings.Repeat("[", 20000) + strings.Repeat("]", 20000) + `}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			status, _, resp := do(t, "POST", srv.URL+"/jobs", body)
			if status != http.StatusBadRequest {
				t.Errorf("POST = %d %v, want 400", status, resp)
			}
			assertNoInternals(t, resp)
		})
	}
}

// An unexpected database failure is a 500 with a generic message: no SQL,
// driver, or connection details.
func TestDatabaseFailureIsSanitized(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(api.New(store.New(pool), log))
	t.Cleanup(srv.Close)
	pool.Close() // every query now fails

	for _, req := range []struct{ method, path, body string }{
		{"POST", "/jobs", `{"idempotency_key": "k"}`},
		{"GET", "/jobs/1", ""},
	} {
		status, _, resp := do(t, req.method, srv.URL+req.path, req.body)
		if status != http.StatusInternalServerError || resp["error"] != "internal server error" {
			t.Errorf("%s %s = %d %v, want 500 internal server error", req.method, req.path, status, resp)
		}
	}
}

func assertNoInternals(t *testing.T, resp map[string]any) {
	t.Helper()
	msg, _ := resp["error"].(string)
	for _, leak := range []string{"SQLSTATE", "pgx", "pgconn", "postgres", "jsonb", "createJobRequest"} {
		if strings.Contains(msg, leak) {
			t.Errorf("error message %q exposes %q", msg, leak)
		}
	}
}

// A client that sends its headers and part of its body, then stalls, is cut
// off with 408 once the server's ReadTimeout passes, instead of holding the
// connection and handler forever. Uses the same NewServer as cmd/api, with a
// short ReadTimeout so the test is quick; the assertion deadline is generous.
func TestStalledRequestBodyTimesOut(t *testing.T) {
	t.Parallel()
	limits := api.DefaultLimits
	limits.ReadTimeout = 300 * time.Millisecond
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	// The handler rejects the request before reaching the store.
	srv := api.NewServer("", api.New(store.New(nil), log), limits)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	partial := `{"idempotency_key": "k"`
	fmt.Fprintf(conn, "POST /jobs HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\n"+
		"Content-Length: 1000\r\n\r\n%s", partial)
	// ...and never send the rest.

	if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no response to stalled request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Errorf("status = %d, want 408", resp.StatusCode)
	}
}

func TestDefaultLimitsAreBounded(t *testing.T) {
	l := api.DefaultLimits
	for name, d := range map[string]time.Duration{
		"ReadHeaderTimeout": l.ReadHeaderTimeout,
		"ReadTimeout":       l.ReadTimeout,
		"WriteTimeout":      l.WriteTimeout,
		"IdleTimeout":       l.IdleTimeout,
	} {
		if d <= 0 || d > time.Minute*5 {
			t.Errorf("%s = %v, want a positive bound of at most 5m", name, d)
		}
	}
}
