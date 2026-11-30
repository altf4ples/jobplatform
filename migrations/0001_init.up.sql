CREATE TABLE jobs (
    id           UUID PRIMARY KEY,
    type         TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    status       TEXT        NOT NULL,
    attempts     INT         NOT NULL DEFAULT 0,
    max_attempts INT         NOT NULL DEFAULT 3,
    last_error   TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ
);

CREATE INDEX jobs_pending_idx
    ON jobs (created_at)
    WHERE status = 'pending';

CREATE INDEX jobs_running_stale_idx
    ON jobs (started_at)
    WHERE status = 'running';

CREATE INDEX jobs_type_status_idx ON jobs (type, status);