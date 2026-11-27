# Fray

Fray is a Go tool for testing whether a job-processing system recovers correctly from failure. It runs a PostgreSQL-backed job queue with an HTTP API and separate worker processes, then crashes those workers on purpose and checks that every job is still processed exactly once.

The hard part of a job queue is not the happy path. It is what happens when a worker dies halfway through:

1. A worker claims a job.
2. It performs a database operation (the job's *effect*).
3. It crashes before marking the job done.
4. Another worker retries the job.

If the system is built carelessly, the effect happens twice. Fray is built to make that failure observable and to show a design that prevents it.

> **Status:** Milestone 1 (the job processor) is complete. Milestone 2 is in progress: the first crash-recovery experiment, [Experiment 001](#experiments), runs real worker processes and passes. See the [roadmap](#roadmap).

## Architecture

```
 client ──HTTP──▶  API process  ──────▶  PostgreSQL 17  ◀──────  worker process(es)
                   POST /jobs            jobs                    claim → process → complete
                   GET  /jobs/{id}       job_effects
```

- **API** (`cmd/api`) accepts jobs and reports their status. A job is committed to PostgreSQL before the API confirms it.
- **Worker** (`cmd/worker`) claims one job at a time, processes it, and records the result. It is a separate process so it can be killed without affecting the API or the database.
- **PostgreSQL** is the only source of truth, and its clock is the only clock used for leases.

Job lifecycle:

```
queued ──claim──▶ processing ──complete──▶ completed
                     │
                     └── lease expires (worker crashed or stalled) ──▶ claimable again
```

## How correctness is enforced

| Problem | Mechanism |
| --- | --- |
| Duplicate submissions | Unique `idempotency_key`. A repeat with an equivalent payload returns the original job; a different payload returns `409`. Safe under concurrent requests. |
| Two workers claiming the same job | `SELECT … FOR UPDATE SKIP LOCKED`. |
| A crashed worker abandoning a job | Each claim is a time-limited lease. Expired leases are reclaimed automatically. |
| A stale worker finishing a job it no longer owns | Completion is fenced: same worker ID, same attempt number, and a lease still valid by the database clock, checked after taking the job's row lock. |
| Effect recorded but job not marked done | The effect and the completion commit in **one transaction**. A primary key also allows at most one effect per job. |
| A worker hanging while holding the job's lock | Completion transactions run under PostgreSQL's `transaction_timeout`, so the server releases the lock even if the worker process is frozen. |
| Lossy payload handling | Payloads are never decoded into floating point, so numbers like `9007199254740993` are preserved exactly. |

Each mechanism has an integration test against real PostgreSQL. Each correctness bug found during review has a regression test, checked to fail on the code before the fix. The full design, including the failure assumptions and crash windows, is in [DESIGN.md](DESIGN.md).

## Experiments

Experiments run real worker processes and real signals against a real PostgreSQL database, then check the database to see whether recovery was correct. A worker can be stopped at a named fault point only when it is built with `-tags faultinject`. A normal build contains no fault-injection code (see [DESIGN.md §14](DESIGN.md#14-fault-injection-test-builds-only)).

| # | Failure | Status |
| --- | --- | --- |
| 001 | Worker killed after claiming a job, before processing it | Implemented, passing |

### Experiment 001: crash after claim

**Question:** if a worker dies holding a job, does the job still get done, and only once?

1. **Submit.** One job is submitted.
2. **Claim and pause.** Worker A, a fault-injection build with a 2-second lease, claims the job and pauses. The database shows the claim committed, with no effect yet.
3. **Crash.** Fray kills worker A with `SIGKILL` and confirms that the signal is what ended it. The job is left `processing` under A's lease.
4. **Wait for expiry.** Fray waits until PostgreSQL's own clock shows the lease has expired. There are no fixed sleeps.
5. **Recover.** Only then does it start worker B, a normal build, which reclaims the job.

Observed result:

| Final status | Attempts | Effects |
| --- | --- | --- |
| `completed` | 2 | **1** |

What the experiment verifies:

- **The crash was real.** Worker A was killed with `SIGKILL`, and the experiment checks that this signal is what ended it.
- **The lease really expired.** Before worker B starts, Fray polls PostgreSQL until `lease_until < now()` by the database's own clock, the same check the claim query uses. It does not assume expiry from elapsed time on the test machine.
- **Recovery was correct.** Worker B reclaimed the job on attempt 2. The final status was `completed`, and exactly one effect was recorded, written in the same database transaction as the completion.

It passed five repeated runs under Go's race detector. Breaking the lease-reclaim rule makes it fail.

**Scope:** this covers one failure window, a crash after the claim and before processing. It does not cover crashes during completion, a stalled worker that is still running when its lease expires, or external side effects outside the database. Those are later experiments.

Run it (PostgreSQL must be running; see [Testing](#testing)):

```sh
go test -race -v -run TestCrashAfterClaimRecoversOnNextAttempt ./cmd/worker/
```

## Quick start

Requirements: Go 1.27+, and Docker with Docker Compose.

```sh
# Start PostgreSQL (bound to 127.0.0.1 only)
docker compose up -d --wait

export DATABASE_URL='postgres://fray:fray@localhost:5432/fray?sslmode=disable'

go run ./cmd/api       # terminal 1: listens on 127.0.0.1:8080
go run ./cmd/worker    # terminal 2: needs DATABASE_URL exported too
```

Submit a job and check on it:

```sh
curl -X POST localhost:8080/jobs \
  -d '{"idempotency_key": "order-1", "payload": {"amount": 5}}'
# 201 Created, status "queued"

curl localhost:8080/jobs/1
# status "completed" once the worker has processed it
```

The `fray`/`fray` credentials are for local development only. Every setting is listed in [.env.example](.env.example).

## API

| Endpoint | Description |
| --- | --- |
| `GET /health` | Reports that the process is up. |
| `POST /jobs` | Body: `{"idempotency_key": "...", "payload": {...}}`. Returns `201` (new), `200` (equivalent repeat), `409` (key reused with a different payload), `400` (invalid input), `408` (body not received in time), `413` (body over 1 MiB). |
| `GET /jobs/{id}` | Returns the job, including `status`, `attempt_count` and any current lease. |

Unexpected server errors return a generic `500`. Details are logged, never returned to the client.

## Testing

```sh
docker compose up -d --wait
export FRAY_TEST_DATABASE_URL='postgres://fray:fray@localhost:5432/fray?sslmode=disable'
go test -race ./...
```

- Tests run against real PostgreSQL; the database is not mocked.
- Each test gets its own schema, so tests run in parallel without sharing state.
- Lease expiry is simulated deterministically rather than by sleeping. The exception is Experiment 001, which waits for a real lease to expire by PostgreSQL's clock.
- Worker-process tests build the worker binary themselves, with and without `-tags faultinject`. Every worker they start must confirm that it uses only its own test schema before it does any work.
- Without `FRAY_TEST_DATABASE_URL`, integration tests are **skipped** (shown with `go test -v`), not reported as passing.

## Project layout

```
cmd/api/          HTTP API process
cmd/worker/       worker process
internal/store/   schema, job storage, claiming and completion
internal/api/     HTTP handlers, validation and server limits
internal/worker/  claim → process → complete loop
internal/testdb/  per-test PostgreSQL schema helper
```

The only third-party dependency is [`pgx`](https://github.com/jackc/pgx), the PostgreSQL driver.

## Security

Fray is a local development tool and has **no authentication**. By default, both the API and PostgreSQL listen only on `127.0.0.1`. All SQL is parameterized, request bodies and headers are size-limited, and the HTTP server has read, write and idle timeouts. Controls, evidence and known limitations are listed in [SECURITY.md](SECURITY.md). Do not expose Fray to an untrusted network.

## Roadmap

- [x] **Milestone 1:** PostgreSQL job queue, HTTP API, a fenced worker, and integration tests.
- [ ] **Milestone 2:** controlled worker crashes and automated recovery verification, including a deliberately vulnerable worker that shows a real duplicate effect.
  - [x] Build-tagged fault injection, kept out of production builds
  - [x] Experiment 001: SIGKILL after claim, recovered on attempt 2 with one effect
  - [ ] More failure windows and the deliberately vulnerable worker
- [ ] **Milestone 3:** reproducible experiments and reporting.
- [ ] **Later:** OpenTelemetry tracing, GitHub Actions CI, and Azure deployment.

## Documentation

- [DESIGN.md](DESIGN.md): architecture, schema, lifecycle, leases and the failure model.
- [SECURITY.md](SECURITY.md): security and reliability standards, and known limitations.
- [AGENTS.md](AGENTS.md): development rules followed by the AI coding assistants used on this project.

## License

[MIT](LICENSE)
