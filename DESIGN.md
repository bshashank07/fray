# Fray — System Design

## 1. Project Overview

Fray is a distributed systems reliability testing tool built with Go.

It simulates backend failures, such as worker crashes, delayed processing, and repeated job execution, to test how reliably a system recovers.

The goal is to demonstrate backend engineering, concurrency, database transactions, fault tolerance, automated testing, and eventually cloud infrastructure.

Fray should be a real engineering project with reproducible experiments, not just a visual simulation.

## 2. Core Problem

Distributed systems can fail at unexpected moments.

For example:

1. A client submits a job.
2. A worker claims the job.
3. The worker performs a database operation.
4. The worker crashes before acknowledging completion.
5. Another worker retries the job.

Without proper handling, the system might execute the same business operation twice.

Fray will reproduce situations like this and test whether the system handles them correctly.

## 3. Technology Stack

**Initial stack:**
- Go for the HTTP API, workers, and testing tools
- PostgreSQL for durable job storage
- Docker Compose for local services
- Go's built-in testing package
- Git and GitHub for version control

**Later additions:**
- OpenTelemetry for tracing and observability
- GitHub Actions for CI/CD
- Azure for cloud deployment
- Performance benchmarking and reporting

**Out of scope for the first version:**
- React dashboard
- Kubernetes
- AI integrations
- Additional message brokers
- Complex microservice architectures

## 4. Initial Architecture

The first version will contain four main components.

### HTTP API

Accepts new jobs and allows clients to check job status.

Initial endpoints:

- `GET /health` — Check whether the server is running.
- `POST /jobs` — Submit a job with an idempotency key.
- `GET /jobs/{id}` — Retrieve a job's status.

### PostgreSQL Database

Stores jobs, processing status, retry information, and completed business effects.

Jobs must be committed to the database before the API reports successful acceptance.

### Worker

A background Go worker that:

1. Claims an available job.
2. Marks the job as processing.
3. Performs a simple database-backed business operation.
4. Records the result.
5. Marks the job as completed.

Workers must use database transactions and safe job claiming to avoid conflicting updates.

### Testing Harness

Initially, automated Go tests verify job submission, processing, and database behavior.

Later, a fault-injection controller will deliberately crash workers at specific stages and evaluate whether the system recovers correctly.

## 5. Database Design

Two tables. The authoritative definition is `internal/store/schema.sql`, applied at startup by `store.Migrate` (idempotent, serialized with an advisory lock so the API and worker can start at the same time).

### jobs

- `id` — `BIGINT` identity primary key. Readable in tests and logs; nothing needs unguessable IDs yet.
- `idempotency_key` — `TEXT NOT NULL UNIQUE`. Client-provided request identifier. The unique constraint is what makes concurrent duplicate submissions safe.
- `payload` — `JSONB NOT NULL DEFAULT '{}'`. The job's input.
- `status` — `queued`, `processing`, or `completed` (enforced with a `CHECK`).
- `attempt_count` — Number of times the job has been claimed. Also the fencing token (see §7).
- `leased_by` — ID of the worker holding the job.
- `lease_until` — When the lease expires and another worker may reclaim the job.
- `created_at`, `updated_at` — Timestamps.

A `CHECK` constraint (`jobs_lease_matches_status`) enforces that a `processing` job has **both** `leased_by` and `lease_until`, and any other job has **neither**. Impossible states cannot be stored, so tests can assert against the database rather than trusting the code.

**Schema upgrades.** There is no migration tool yet. `Migrate` uses `CREATE TABLE IF NOT EXISTS`, so it creates missing tables but never alters existing ones: a changed definition in `schema.sql` does not reach an existing database.

- A disposable local database (synthetic test data only) may be recreated with `docker compose down -v`, but only with the project owner's explicit approval.
- A database with data worth preserving must be upgraded with explicit, reviewed SQL inside a transaction, after a backup (`pg_dump`). For example, the stricter lease constraint introduced in Milestone 1:

  ```sql
  BEGIN;
  -- Inspect rows the new rule would reject before changing anything.
  SELECT id, status, leased_by, lease_until FROM jobs
  WHERE NOT ((status = 'processing' AND leased_by IS NOT NULL AND lease_until IS NOT NULL)
          OR (status <> 'processing' AND leased_by IS NULL AND lease_until IS NULL));
  ALTER TABLE jobs DROP CONSTRAINT jobs_lease_matches_status;
  ALTER TABLE jobs ADD CONSTRAINT jobs_lease_matches_status CHECK (
      (status = 'processing' AND leased_by IS NOT NULL AND lease_until IS NOT NULL)
      OR (status <> 'processing' AND leased_by IS NULL AND lease_until IS NULL)
  ) NOT VALID;                                   -- new and updated rows are checked immediately
  ALTER TABLE jobs VALIDATE CONSTRAINT jobs_lease_matches_status;  -- fails if old rows violate it
  COMMIT;
  ```

  If validation fails, fix or remove the offending rows deliberately; never discard data silently. A versioned migration tool is future work, to be added when a database with real data exists.

### job_effects

Stores the database-backed business effect produced by processing a job.

- `job_id` — Primary key, references `jobs(id)`.
- `result` — Result of the operation.
- `created_at` — Effect timestamp.

`job_id` is the primary key rather than a separate `id` plus a unique `job_id`: same guarantee (at most one recorded effect per job), one fewer column.

The business operation is deliberately simple so correctness is easy to verify: the result is the job's payload as stored by PostgreSQL, with whitespace removed (`json.Compact`). The worker never decodes payload values, so numbers keep their exact digits; decoding into Go's `float64` would round `9007199254740993` and fail on `1e400`.

**JSONB normalization.** "Equivalent payload" and the effect's result are defined by PostgreSQL's JSONB form, not the client's original text:

- Object keys are reordered and whitespace is discarded.
- Duplicate keys keep only the last value (`{"a":1,"a":2}` → `{"a": 2}`).
- Numbers are stored as `numeric` and printed in plain decimal form: `1E2` → `100`, `1e400` → a 401-digit integer. Trailing zeros are kept (`1.10` stays `1.10`).

PostgreSQL rejects some valid JSON: `\u0000` in strings, unpaired UTF-16 surrogates, numbers outside `numeric`'s range, and very deep nesting. These return `400`, not `500`.

## 6. Job Lifecycle

Normal processing:

`queued → processing → completed`

A worker claims a job by leasing it, processes it, then completes it. If the worker crashes or stalls before completing, the lease eventually expires and the job becomes claimable again:

```
queued ──claim──▶ processing ──complete──▶ completed
                     │
                     └── lease expires ──▶ claimable again (attempt_count + 1)
```

All timestamps come from the database clock, never from worker clocks, so lease expiry is unambiguous across machines. Note that `now()` is fixed at the start of a transaction, while `clock_timestamp()` is the actual current time; completion uses the latter (see §7).

### Submit (`POST /jobs`)

A single statement: `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING ...`. The job is committed before the API responds.

| Request | Response |
| --- | --- |
| New key | `201 Created`, new job, `Location: /jobs/{id}` |
| Existing key, equivalent payload | `200 OK`, existing job |
| Existing key, different payload | `409 Conflict` |

Payloads are compared as JSONB, so key order and whitespace do not matter.

Request validation (all server-side, in `internal/api`):

| Problem | Response |
| --- | --- |
| Malformed JSON, wrong field type, unknown field, missing or blank key, key over 255 bytes, control characters in key | `400` |
| Anything other than whitespace after the JSON object (`{...}]`, `{...} {}`) | `400` |
| Value PostgreSQL cannot store (see §5) | `400`, fixed message |
| Body over 1 MiB | `413` |
| Body not fully received within the read timeout | `408` |
| Unexpected database failure | `500` `internal server error`; details only in server logs |

Notes on this behavior:

- **400 versus 413.** The body is decoded as it streams in, through a 1 MiB limit. Whichever problem is found first decides the status: a syntax error within the first 1 MiB gives `400` even if the body is larger; `413` means the limit was reached before any syntax error (including a valid object followed by more than 1 MiB of trailing data).
- **Idempotency-key normalization.** Leading and trailing Unicode whitespace is trimmed (`strings.TrimSpace`) before any other check, so `"k"` and `" k "` are the same key, and the stored key is the trimmed one. After trimming, the key must be non-empty, at most 255 bytes, and free of control characters (`unicode.IsControl`: C0, DEL, C1, so an interior tab or newline is rejected). Other characters, including invisible format characters such as U+200B, are accepted and compared byte for byte. Invalid UTF-8 is replaced with U+FFFD by Go's JSON decoder before these checks.

Concurrent requests with the same key: the unique constraint guarantees only one insert wins. A losing `INSERT ... ON CONFLICT` waits for the winning transaction to commit, then returns no row. The follow-up `SELECT` is a new statement, and under PostgreSQL's default `READ COMMITTED` isolation each statement takes a fresh snapshot, so it sees the committed row. Jobs are never deleted, so the row is always found.

### Claim

A single statement, committed immediately:

```sql
UPDATE jobs
SET status = 'processing', attempt_count = attempt_count + 1,
    leased_by = $worker, lease_until = now() + $lease, updated_at = now()
WHERE id = (
  SELECT id FROM jobs
  WHERE status = 'queued' OR (status = 'processing' AND lease_until < now())
  ORDER BY id
  FOR UPDATE SKIP LOCKED
  LIMIT 1)
RETURNING id, attempt_count, payload;
```

`FOR UPDATE SKIP LOCKED` lets concurrent workers claim different jobs without blocking on, or double-claiming, the same row. The `lease_until < now()` clause is how abandoned jobs are recovered.

### Complete

One transaction:

```sql
BEGIN;
SELECT set_config('transaction_timeout', '5000ms', true);  -- this transaction only (§7)
SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE;   -- take the row lock first
UPDATE jobs SET status = 'completed', leased_by = NULL, lease_until = NULL,
                updated_at = clock_timestamp()
WHERE id = $1 AND status = 'processing'
  AND attempt_count = $attempt AND leased_by = $worker
  AND lease_until > clock_timestamp();
-- 0 rows → ROLLBACK, report "lease lost"
INSERT INTO job_effects (job_id, result) VALUES ($1, $result);
COMMIT;
```

The effect and the completion commit atomically: either both happen or neither does.

## 7. Leases and Fencing

Completion succeeds only if the worker still holds a valid lease: same worker ID, same attempt number, and an unexpired lease.

- **Attempt number (fencing token).** Worker A stalls past its lease; worker B reclaims the job, which increments `attempt_count`. When A wakes up, its completion matches zero rows and rolls back. Worker IDs alone are not enough, because a restarted worker might reuse its ID.
- **Unexpired lease.** A worker whose lease has expired may not complete, even if nobody has reclaimed the job yet. The job stays `processing` and is retried, which is safe because nothing was recorded.
- **Precise cutoff.** A completion is valid only if `lease_until > clock_timestamp()` when the check runs, and the check runs only after the completing transaction holds the job's row lock. `now()` is not used: it is fixed at transaction start, so a completion that waited for the lock past the lease's expiry would wrongly be accepted. Once the check passes, the job cannot be reclaimed before commit, because the claim query skips locked rows. The commit itself may land a few milliseconds after `lease_until`; that is safe for the same reason.
- **Claim timing.** The claim runs as its own single-statement transaction and never waits for locks (`SKIP LOCKED`), so its `now()` is effectively the current time.
- **Row lock ordering.** The row lock is taken before the effect `INSERT`, which serializes any workers racing to complete the same job.
- **Stalled completion transactions.** Because the claim query skips locked rows, a worker that hangs inside its completion transaction while holding the row lock would block recovery of that job indefinitely, even after its lease expired. Fencing keeps this *safe* (no duplicate effect), but recovery also needs the lock released. So each completion transaction sets PostgreSQL 17's `transaction_timeout` as its first statement, locally (`set_config(..., true)`), defaulting to 5s and configurable with `FRAY_COMPLETION_TIMEOUT`. The worker requires it to be shorter than the lease and at most 2147483647 ms (PostgreSQL's `transaction_timeout` limit, about 24.8 days); either violation stops the worker at startup. If the timeout fires, whether the worker is idle between statements or a statement is slow, the **server** terminates that session and rolls the transaction back: no effect, the lock is released, and the job is reclaimed after its lease expires. This is enforced by PostgreSQL rather than the Go client, so it works even if the worker process is completely hung. The setting reverts at the end of the transaction, so the API, claims, and the session default are unaffected.

Jobs are expected to finish well within their lease (default 30s, configurable with `FRAY_LEASE_DURATION`). Lease renewal for long-running jobs is future work.

## 8. Failure Assumptions and Crash Windows

Assumptions:

- PostgreSQL is durable (committed data survives) and its clock is the single time source; worker clocks are not trusted.
- Workers can crash or stall at any point, including inside an open transaction.
- PostgreSQL enforces `transaction_timeout` (requires PostgreSQL 17 or later).
- Processing plus completion normally finishes well within the lease; lease renewal is not implemented.

Recovery is eventual, not immediate: a job abandoned by a crashed or stalled worker becomes claimable once its lease has expired and any lock it held has been released (at most the completion timeout after the stall began).

| Crash point | State left behind | Recovery |
| --- | --- | --- |
| Before claim commits | Job still `queued` | None needed |
| After claim, before complete | `processing` with a lease | Lease expires; job reclaimed (next attempt) |
| During complete, before commit | Transaction rolled back; still `processing` | Same as above |
| Hung inside complete, holding the row lock | `processing`; row locked | Server ends the transaction after the completion timeout; then as above |
| After complete commits | `completed`, one effect | None needed |

A graceful worker shutdown mid-job takes the same path as a crash: the job is abandoned and recovered after its lease expires.

## 9. Planned Vulnerable Fixture (later milestone)

In the correct implementation, the window "effect committed, completion not committed" cannot exist, because both commit in one transaction. To show *why* that matters, a later milestone will add an intentionally vulnerable worker, isolated in test fixtures and never in the production code:

- It records the effect and acknowledges completion in **separate** commits.
- Its effect must not be protected by a uniqueness constraint (for example, incrementing a counter or account balance in a fixture-only table), so that a duplicate is a genuine, observable correctness failure rather than one silently blocked by `job_effects`' primary key.
- Fault injection crashes it after the effect commits but before completion commits. After lease expiry, the job is retried and the effect is applied twice.

The same experiment against the correct implementation must show exactly one effect.

## 10. Code Layout

```
cmd/api/        HTTP API process
cmd/worker/     worker process
internal/store/ schema, connection, CreateJob/GetJob/ClaimJob/CompleteJob
internal/api/   HTTP handlers: GET /health, POST /jobs, GET /jobs/{id}
internal/worker/ Claim → Process → Complete loop
internal/testdb/ test helper: isolated schema per test
```

The API and worker are separate processes so a worker can be killed (including `kill -9`) without affecting the API. The worker's claim, process and complete steps are separate functions so tests can stop between any two of them.

Only one third-party dependency: `github.com/jackc/pgx/v5` (with `pgxpool`).

## 11. Testing Strategy

- Integration tests run against real PostgreSQL from Docker Compose; the database is not mocked.
- Each test gets its own uniquely named schema (created, migrated, and dropped by `internal/testdb`), so tests and packages run in parallel without sharing state.
- Lease expiry is simulated by moving `lease_until` into the past (`testdb.ExpireLease`), never by sleeping. Test leases are long (minutes) so they never expire by accident on slow CI machines. The exception is the crash experiment (§14), which uses a real 2s lease and waits for PostgreSQL's clock to pass it.
- One test must observe real expiry: a completion blocked on the row lock while the lease expires. It waits about one second and synchronizes on PostgreSQL's lock state (`pg_blocking_pids`), not on sleeps.
- A stalled completion is simulated with a test-only hook (`export_test.go`) that blocks `CompleteJob` right after it takes the row lock. The test shows that, with no effective timeout, the expired job cannot be reclaimed, and that with a 300ms timeout the server ends the transaction and the job is recovered with exactly one effect. It waits for that outcome by polling with a generous deadline, not with fixed sleeps.
- Transaction failures are injected with a test-schema-only trigger that makes the effect `INSERT` fail after the status `UPDATE`; the test checks that everything rolled back and the job is recovered normally.
- Negative tests cover malformed and trailing JSON, oversized bodies, stalled request bodies, unstorable values, inconsistent lease fields, and sanitized database errors.
- If `FRAY_TEST_DATABASE_URL` is unset, integration tests are skipped with an explicit message; skipped tests must be reported as skipped, not passed.

## 12. Running Locally

```sh
docker compose up -d --wait
export DATABASE_URL='postgres://fray:fray@localhost:5432/fray?sslmode=disable'
go run ./cmd/api      # terminal 1
go run ./cmd/worker   # terminal 2

curl -X POST localhost:8080/jobs -d '{"idempotency_key":"order-1","payload":{"amount":5}}'
curl localhost:8080/jobs/1

FRAY_TEST_DATABASE_URL="$DATABASE_URL" go test -race ./...
```

`.env.example` lists every setting. The `fray`/`fray` credentials are for local development only.

## 13. Local Security Defaults

The local MVP has no authentication, so it must not be reachable from other machines by default:

- The API listens on `127.0.0.1:8080`. Set `FRAY_ADDR` (for example `:8080`) to expose it.
- PostgreSQL's published port is bound to `127.0.0.1`. Set `FRAY_POSTGRES_BIND` to expose it.
- HTTP server limits (`api.DefaultLimits`): 5s to send headers, 10s to send the whole request, 15s to write the response, 60s idle keep-alive, 64 KiB of headers, 1 MiB of body.
- All SQL is parameterized.
- Worker completion transactions are limited by the server-enforced completion timeout (§7).

**HTTP timeouts do not bound database work.** The server's read and write timeouts limit how long a client may take to send a request and when the connection is closed. They do not cancel the handler or its database queries. A handler's context is cancelled only if the client disconnects. API database calls are single short statements, but a slow or lock-blocked query is not cut off by any API-side limit today.

Not addressed yet (required before any public deployment; see SECURITY.md): authentication, rate limiting, TLS, least-privilege database roles, and per-request database timeouts for the API.

## 14. Fault Injection (test builds only)

Milestone 2 stops real worker processes at named points. The mechanism is split so that a production binary cannot be told to fault:

- `internal/worker` has `Config.Hooks`, callbacks at fixed points in `RunOnce`. They are nil unless set, and nil hooks do nothing.
- Only `cmd/worker/fault_on.go`, compiled solely with `go build -tags faultinject`, reads `FRAY_FAULT_POINT` and installs hooks. In a normal build, `cmd/worker/fault_off.go` returns no hooks and the variable is never read. A test checks that the normal binary contains none of the fault-injection strings, and that it processes jobs normally even with `FRAY_FAULT_POINT` set.
- An unknown fault point makes the tagged worker exit with an error, so a misspelled experiment fails instead of silently running without its fault.

Supported fault points:

| Point | Where the worker pauses |
| --- | --- |
| `after-claim` | After the claim has committed, before the job is processed or completed |

At a fault point, the tagged worker writes one JSON line to stderr and blocks until it is stopped:

```json
{"fray_fault":"after-claim","job_id":1,"attempt":1,"worker_id":"w-a","pid":4242}
```

The harness waits for this line instead of sleeping, so it acts on the process at exactly that point. On SIGKILL the process dies there. On SIGTERM it abandons the job unprocessed. Either way the job is left `processing` under its lease, to be recovered by another worker.

Worker processes started by tests connect through `testdb.NewWithURL`:

- The URL sets `search_path` to the test's own schema. `search_path` only selects which schema **unqualified** SQL uses. Fray's SQL is all unqualified, so the worker reads and writes the test's tables.
- Before any process uses the URL, a preflight check connects with it and verifies that `current_schema()` is the test schema.
- The harness also starts every worker with `FRAY_REQUIRE_SCHEMA` set to the test schema. Every new connection the worker opens must have exactly that schema as its effective search path (`current_schemas(false)`). Requiring it *alone*, not just first, means a schema later on the path, such as `public`, cannot satisfy a name the test schema lacks. The check runs in pgxpool's `AfterConnect`, so replacement connections are checked before they enter the pool, too. If the first connection fails the check, the worker exits before migrating or claiming anything; a later failing connection fails only the operation that needed it. The harness waits, with a deadline, for the worker's log line confirming the check. `FRAY_REQUIRE_SCHEMA` is an ordinary worker setting in both builds, not part of fault injection.
- `search_path` is **not a security boundary**. The shared local development role (`fray`) can still reach other schemas, including the default `public` tables, with schema-qualified names. Per-test schemas keep tests from colliding; they do not isolate untrusted code.

Every database operation made by `internal/testdb` (schema setup, migration, helper queries, teardown) and by the worker-process tests in `cmd/worker` runs under a deadline, so a query blocked inside PostgreSQL fails the test instead of hanging it. Operations made by other packages' tests through the store's own pool are not individually bounded and rely on `go test`'s overall timeout. The harness stops and reaps every worker process it started before the test schema is dropped, including when an assertion fails, and it only ever signals processes it started.

### Experiment: crash after claim (`TestCrashAfterClaimRecoversOnNextAttempt`)

Each step waits on an observable condition, never on a fixed sleep:

1. The test submits one job through the store.
2. Worker A (a `faultinject` build, `FRAY_FAULT_POINT=after-claim`, 2s lease, 1s completion timeout) claims it. The harness waits for A's marker and checks the job ID, attempt 1, worker ID and PID.
3. From its own connection, the harness confirms the claim is committed: the job is `processing` on attempt 1, leased by A, with no effect. It records the lease deadline and checks, by PostgreSQL's clock, that this is A's 2s lease and is still live.
4. The harness sends SIGKILL to A and checks that A's wait status says it was killed by SIGKILL. The job is unchanged, with the same lease deadline and no effect.
5. The harness polls `lease_until < now()`, the same test the claim query uses, until the lease has expired by PostgreSQL's clock (bounded to the lease plus 15s). It fails if the lease changes meanwhile.
6. Only then does it start worker B, a normal build without fault injection.
7. B completes the job on attempt 2, and exactly one effect is recorded, with the expected result.

This experiment shows recovery from a crash after the claim. It does not cover crashes during completion, a stalled worker whose lease expires while it is still running, or more than two workers. Those are later steps.

## 15. Development Process

Git, review, and repository-safety rules for contributors and AI assistants are in [AGENTS.md](AGENTS.md) (identical to CLAUDE.md).
