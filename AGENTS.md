
# Fray — AI Development Instructions

These instructions apply equally to Claude Code and Codex.
CLAUDE.md and AGENTS.md must stay identical; change both together.

## Project Overview
Fray is a Go-based distributed systems reliability testing tool.

It uses a PostgreSQL-backed job queue, concurrent workers,
and controlled failures to test job recovery, idempotency,
and fault tolerance.

The goal is to build a technically strong portfolio project
for SWE, backend, and cloud engineering internships.

## Required Reading
- DESIGN.md — architecture, schema, job lifecycle, failure model.
- SECURITY.md — security and reliability standards.

Read both before significant changes or reviews.

## Technology Stack
Current:
- Go (standard library first)
- PostgreSQL
- Docker Compose
- Go testing package

Later:
- OpenTelemetry
- GitHub Actions
- Azure

Not yet:
- React dashboard
- Kubernetes
- AI integration
- Additional message brokers

Not part of the local MVP: Supabase, CAPTCHA, user
authentication, or other unrelated infrastructure.

## Development Rules
1. Read DESIGN.md before making architectural changes.
2. Inspect existing code before editing.
3. Implement one small feature at a time.
4. Explain important engineering decisions in simple language.
5. Ask for approval before starting a new major milestone.
6. Once a milestone is approved, implement and test it.
7. Prefer readable, idiomatic Go and minimal dependencies.
8. Add automated tests for important functionality.
9. Never fabricate benchmark results or test outcomes.
10. Never add unnecessary features or dependencies.

## Correctness Requirements
Under the documented failure assumptions:

- Successfully persisted jobs must remain recoverable.
- Retries must not duplicate transactional business effects.
- Jobs abandoned by crashed workers must eventually become
  eligible for recovery.
- Concurrent workers must claim jobs safely.
- Stale workers must not complete jobs they no longer own.

Use deterministic fault injection to verify these properties.

Keep intentionally vulnerable examples isolated in test
fixtures, not in the production implementation.

## Security Standards
Follow SECURITY.md. In particular:

- Validate every request on the server.
- Use parameterized SQL; never build queries from untrusted values.
- Never expose secrets, SQL errors, or internal details in
  responses or logs.
- Keep local infrastructure private (bind to 127.0.0.1 by
  default; wider exposure only through explicit configuration).
- Limit resource consumption (body sizes, timeouts, bounded
  goroutines and retries).
- Add negative tests for invalid and malicious input.
- Review dependency and credential risks before deployment.

## Testing
After implementing a feature, run:

- gofmt
- go test ./...
- go vet ./...

For concurrency-related code, also run:

- go test -race ./...

Integration tests need PostgreSQL (`docker compose up -d --wait`)
and `FRAY_TEST_DATABASE_URL`. Without it they are skipped; report
skipped tests as skipped, never as passed.

Regression tests for a bug should be shown to fail on the code
before the fix.

Report what passed, what failed, and what remains untested.

## Git and GitHub
- Use my repository-configured Git author identity.
- Follow my Claude Code attribution settings.
- Never override the Git author or committer.
- Commit after each small, meaningful, independently tested
  unit of work, only with my approval.
- Do not make artificial commits or manipulate timestamps.
- Show me the changes and test results before committing.
- Ask for approval before committing or pushing.
- Never force-push or rewrite history without approval.
- Never commit secrets, credentials, or .env files.
- Use clear commit messages such as:
  feat: add PostgreSQL job storage
  test: add worker recovery tests
  fix: prevent duplicate job effects

## GitHub Commit Strategy — Important

The project owner wants a genuine, consistent GitHub
contribution history throughout development.

Do NOT wait until the entire project is finished to commit.

### Commit Frequency
- Break large milestones into small, logical changes.
- Propose a commit whenever a meaningful, tested unit
  of work is completed.
- Prefer several focused commits throughout development
  instead of one massive commit at the end.
- Commit regularly as real progress is made.
- Never create filler commits to inflate activity.
- Never manipulate timestamps or backdate commits.

### Git Identity
- Use my configured Git author name and email.
- Do not replace my Git identity with an AI identity.
- Follow my configured AI attribution preferences.
- Do not claim that work was unaided if disclosure
  is required by an employer, course, or project.

### Before Every Commit
1. Show me which files changed.
2. Summarize the completed functionality.
3. Run the relevant tests.
4. Propose a short, meaningful commit message.
5. Ask for my approval.
6. Commit only after approval.

### Pushing to GitHub
- Suggest pushing completed commits regularly.
- Ask before pushing.
- Never force-push or rewrite history without approval.
- Never commit secrets or credentials.

## AI Collaboration
- Claude Code is the main implementation assistant.
- Codex independently reviews important changes.
- I make the final architectural decisions.
- I should understand the code before approving a commit.
- Explain major changes and tradeoffs in plain language.

### Role of Each Assistant
Claude Code:
- Implement approved changes.
- Suggest commit boundaries as work progresses.
- Create commits only after approval.

Codex:
- Independently review code and tests.
- Identify issues before important commits.
- Provide file and line references.
- Do not create commits unless explicitly requested.

## Current Milestone
Milestone 1:
- Start PostgreSQL using Docker Compose.
- Connect Go to PostgreSQL.
- Implement POST /jobs.
- Store submitted jobs in PostgreSQL.
- Implement one basic worker.
- Add automated tests.

Do not implement later milestones until approved.


## Repository Safety

- Never delete Docker volumes, reset databases, or remove
  user data without explicit approval.
- Never modify Git history or manipulate commit timestamps.
- Never commit or push without approval.
- Keep changes small, tested, and logically grouped.
- Verify important behavior independently.
- Follow DESIGN.md and SECURITY.md.
- Document known limitations instead of claiming
  unimplemented security protections.
