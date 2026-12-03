UPDATE jobs SET status = 'pending', updated_at = NOW() WHERE status = 'failed';

CREATE TABLE dead_letters (
    id          UUID PRIMARY KEY,
    job_id      UUID NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE RESTRICT,
    job_type    TEXT NOT NULL,
    payload     JSONB NOT NULL,
    attempts    INT NOT NULL,
    max_attempts INT NOT NULL,
    reason      TEXT NOT NULL,
    failed_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX dead_letters_failed_at_idx ON dead_letters (failed_at DESC);
