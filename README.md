# Fray

Fray is a Go tool for testing whether a job-processing system recovers correctly from failure. It runs a PostgreSQL-backed job queue with an HTTP API and separate worker processes. Upcoming milestones will crash and stall those workers on purpose, then check that every job is still processed exactly once.

The hard part of a job queue is not the happy path. It is what happens when a worker dies halfway through:

1. A worker claims a job.
2. It performs a database operation (the job's *effect*).
3. It crashes before marking the job done.
4. Another worker retries the job.

If the system is built carelessly, the effect happens twice. Fray is built to make that failure observable and to show a design that prevents it.

> **Status:** Milestone 1 (the job processor) is complete. Fault injection and recovery experiments are next; see the [roadmap](#roadmap).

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
- Lease expiry is simulated deterministically rather than by sleeping.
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
- [ ] **Milestone 3:** reproducible experiments and reporting.
- [ ] **Later:** OpenTelemetry tracing, GitHub Actions CI, and Azure deployment.

## Documentation

- [DESIGN.md](DESIGN.md): architecture, schema, lifecycle, leases and the failure model.
- [SECURITY.md](SECURITY.md): security and reliability standards, and known limitations.
- [AGENTS.md](AGENTS.md): development rules followed by the AI coding assistants used on this project.

## License

[MIT](LICENSE)
