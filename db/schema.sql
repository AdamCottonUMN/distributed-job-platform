-- Distributed Job Platform — PostgreSQL Schema
-- This schema is also applied automatically via auto-migration in the app.
-- Use this file for reference or manual setup.

CREATE TABLE IF NOT EXISTS jobs (
    id           UUID         PRIMARY KEY,
    task_type    TEXT         NOT NULL,
    status       TEXT         NOT NULL DEFAULT 'queued',
    payload      JSONB        NOT NULL DEFAULT '{}',
    result       JSONB,
    retry_count  INTEGER      NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

-- Index for filtering jobs by status (worker status queries)
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);

-- Index for ordered listing by creation time
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs (created_at DESC);

-- Status constraint — enforces valid state machine values
ALTER TABLE jobs DROP CONSTRAINT IF EXISTS chk_jobs_status;
ALTER TABLE jobs ADD CONSTRAINT chk_jobs_status
    CHECK (status IN ('queued', 'running', 'completed', 'failed'));
