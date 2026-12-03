DROP INDEX IF EXISTS outbox_pending_idx;
CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;
ALTER TABLE outbox DROP COLUMN delayed_until;
ALTER TABLE jobs DROP COLUMN scheduled_at;