ALTER TABLE jobs ADD COLUMN scheduled_at TIMESTAMPTZ;

ALTER TABLE outbox ADD COLUMN delayed_until TIMESTAMPTZ NOT NULL DEFAULT NOW();

DROP INDEX outbox_unpublished_idx;
CREATE INDEX outbox_pending_idx
    ON outbox (delayed_until)
    WHERE published_at IS NULL;