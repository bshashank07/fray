-- Fray schema. Applied at startup by store.Migrate; every statement must be
-- safe to run repeatedly.

CREATE TABLE IF NOT EXISTS jobs (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idempotency_key TEXT        NOT NULL UNIQUE,
    payload         JSONB       NOT NULL DEFAULT '{}',
    status          TEXT        NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'processing', 'completed')),
    attempt_count   INT         NOT NULL DEFAULT 0,
    leased_by       TEXT,
    lease_until     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- A processing job has both lease fields; any other job has neither.
    CONSTRAINT jobs_lease_matches_status CHECK (
        (status = 'processing' AND leased_by IS NOT NULL AND lease_until IS NOT NULL)
        OR
        (status <> 'processing' AND leased_by IS NULL AND lease_until IS NULL)
    )
);

-- The business effect of a job. job_id is the primary key, so a job can
-- never record more than one effect.
CREATE TABLE IF NOT EXISTS job_effects (
    job_id     BIGINT      PRIMARY KEY REFERENCES jobs (id),
    result     TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
