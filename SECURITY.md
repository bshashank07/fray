# Fray — Security and Reliability Standards

## Purpose

Security, correctness, and reliability are requirements throughout Fray's development.

Fray is being developed with AI coding assistants, but AI-generated code must be reviewed, tested, and independently verified.

These requirements are based partly on the pre-launch security checklist provided by the project owner, adapted to Fray's Go, PostgreSQL, Docker, and future Azure architecture.

## 1. API Security

- Validate all incoming requests on the server.
- Reject malformed JSON and invalid field types.
- Enforce request-body and idempotency-key size limits.
- Reject unsupported fields where appropriate.
- Use clear HTTP status codes.
- Never expose internal SQL errors, stack traces, credentials, or sensitive configuration in public responses.
- Add negative tests for malformed requests, duplicate submissions, and invalid inputs.

## 2. Database Security

- Use parameterized SQL queries.
- Never construct queries by concatenating untrusted values.
- Use transactions for operations requiring atomicity.
- Protect database credentials through environment configuration.
- Never commit real passwords, tokens, or connection strings containing secrets.
- Restrict PostgreSQL network exposure during development.
- Use least-privilege database accounts when deploying.
- Test concurrent database operations and transaction failures.

Fray uses PostgreSQL directly. Supabase Row Level Security is not part of the current stack.

## 3. Secrets and Sensitive Data

- Never commit `.env` files containing credentials.
- Maintain `.gitignore` rules and sanitized example configuration.
- Never expose private API keys in frontend code, logs, or responses.
- Review Git changes for accidental credentials before committing.
- Scan dependencies and source code for known vulnerabilities and exposed secrets.
- Rotate credentials immediately if they are exposed.

## 4. Distributed Systems Correctness

Under documented failure assumptions:

- Successfully persisted jobs must remain recoverable.
- Retries must not duplicate transactional business effects.
- Concurrent workers must claim jobs safely.
- Stale workers must not complete jobs they no longer own.
- Worker leases and attempt fencing must be tested.
- Database effects and job completion must commit atomically in the corrected implementation.

Test failures and recovery using reproducible experiments.

Do not claim universal exactly-once execution or guaranteed recovery under every possible failure.

## 5. Reliability and Resource Protection

For local development:

- Use sensible request-size limits.
- Use timeouts where appropriate.
- Avoid unbounded goroutines, retries, queues, and resource consumption.
- Keep PostgreSQL and development services inaccessible from untrusted networks.

Before public deployment:

- Authenticate and authorize fault-injection operations.
- Add appropriate rate limits and workload quotas.
- Configure cloud spending budgets and alerts.
- Restrict public network exposure.
- Protect cloud credentials and service identities.
- Evaluate denial-of-service and resource-exhaustion risks.

Cloud budget alerts are warnings, not guaranteed spending caps.

## 6. Frontend and Authentication Security

These requirements apply only if the corresponding features are introduced.

If Fray later includes user accounts:

- Test authentication and authorization failures.
- Prevent unauthorized access to other users' data.
- Protect sessions and credentials.
- Avoid account-enumeration leaks where appropriate.

If Fray adds a frontend:

- Never put private credentials in browser code.
- Configure CORS for intended browser origins.
- Remember that CORS is not authentication or authorization.
- Evaluate CSRF protections where cookie-based authentication is used.

CAPTCHA is not required unless Fray introduces a public form susceptible to automated abuse.

## 7. Privacy and Legal Considerations

The local MVP should use synthetic experiment data and should not require collecting real users' personal information.

Before collecting personal data:

- Document what is collected and why.
- Document storage locations, retention, and access.
- Review applicable privacy requirements.
- Provide an appropriate privacy notice where required.
- Avoid retaining unnecessary sensitive information.

A generated privacy policy alone does not guarantee legal compliance.

## 8. AI-Assisted Security Reviews

Claude Code must:
- Implement features using these standards.
- Add relevant automated tests.
- Report known limitations.
- Explain significant security decisions.

Codex must:
- Independently inspect implementation and tests.
- Identify confirmed vulnerabilities and potential risks.
- Provide file and line references.
- Distinguish current problems from future deployment concerns.
- Avoid unnecessary recommendations unrelated to the current milestone.

Both assistants must:
- Read this file before significant changes or reviews.
- Never claim an application is secure solely because an AI review passed.
- Never fabricate test results.
- Prefer reproducible tests and verifiable evidence.

## 9. Security Review Gates

### Milestone 1 — Local job processor
- Input validation
- Safe SQL
- Secure local database configuration
- Transaction correctness
- Safe errors
- Negative tests
- Secret review

How Milestone 1 meets this gate (details in DESIGN.md §6, §7 and §13):

| Requirement | Implementation | Evidence |
| --- | --- | --- |
| Server-side validation | Strict single-object JSON body, unknown fields rejected, key length and control-character checks | `internal/api` tests for malformed, trailing and oversized input |
| Safe SQL | Every query is parameterized; no SQL is built from request values | `internal/store/store.go` |
| Safe errors | Known input rejections → fixed `400` message; other failures → `500 internal server error`, details only in logs | `TestCreateJobRejectsUnstorableValues`, `TestDatabaseFailureIsSanitized` |
| Private local infrastructure | API on `127.0.0.1`; PostgreSQL port bound to `127.0.0.1`; wider exposure only via `FRAY_ADDR` / `FRAY_POSTGRES_BIND` | `cmd/api` tests; `docker-compose.yml` |
| Resource limits | 1 MiB body, 64 KiB headers, header/read/write/idle timeouts | `TestStalledRequestBodyTimesOut` |
| Transaction correctness | Effect and completion in one transaction; lease checked with `clock_timestamp()` under the row lock; attempt fencing; schema `CHECK` on lease fields | `internal/store` tests |
| Fault injection kept out of production | `FRAY_FAULT_POINT` is read only in a `-tags faultinject` test build; the normal build contains no fault-injection code. Never build or deploy a `faultinject` binary outside tests | `TestFaultCodeOnlyInTaggedBuild`, `TestNormalWorkerIgnoresFaultPoint` |
| Test workers use only their test schema | Harness-started workers run with `FRAY_REQUIRE_SCHEMA`: every new connection must have exactly the test schema as its effective search path (`current_schemas(false)`), and a worker whose first connection fails exits before migrating or claiming. This is schema selection, not access control: the shared local role can still reach other schemas with qualified names | `TestWorkerRefusesUnexpectedSchema`, `TestSchemaGuardChecksEveryNewConnection` |
| Stalled transactions | Completion transactions limited by PostgreSQL `transaction_timeout` (transaction-local, default 5s, `FRAY_COMPLETION_TIMEOUT`, must be shorter than the lease and within PostgreSQL's 2147483647 ms limit); a hung worker's lock is released by the server | `TestStalledCompletionReleasesLockAfterTimeout` |
| Secrets | No real credentials; `.env` ignored by Git; `.env.example` holds only the local-development `fray`/`fray` credentials that match `docker-compose.yml` | `.gitignore`, `.env.example` |
| Dependencies | One direct dependency (`pgx/v5`); `govulncheck ./...` run before review | Reported in review notes |

Known limitations (acceptable only for local use):

- No authentication, rate limiting, or TLS.
- A shared local superuser database account.
- HTTP server timeouts do not cancel handlers or their database queries; the API has no per-request database timeout. Only worker completion transactions are bounded by the server.
- No migration tool: `Migrate` never alters existing tables. Databases holding data worth preserving must be upgraded with reviewed SQL after a backup (DESIGN.md §5), and local data is never deleted or reset without the owner's explicit approval.

### Milestone 2 — Crash recovery
- Worker lease and fencing checks
- Concurrent worker safety
- Idempotency
- Failure-injection tests
- Recovery correctness

### Milestone 3 — Experiments
- Resource limits
- Reproducible benchmarks
- Reliable experiment isolation
- Accurate reporting

### Milestone 4 — Public/cloud deployment
- Authentication and authorization
- Rate limiting and quotas
- Cloud secrets
- Network restrictions
- Azure budget alerts
- CI security checks
- Privacy review if personal data is collected

## 10. Important Principles

Security is part of development, not an optional feature added at launch.

Do not implement unnecessary enterprise infrastructure for a local MVP. Supabase, CAPTCHA, and user authentication are out of scope for the local MVP.

Prioritize correctness and relevant, testable controls.

A passing security scanner does not guarantee security.

Every confirmed high-severity security problem must be addressed before public deployment.