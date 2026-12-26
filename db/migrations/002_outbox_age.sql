-- Existing rows have no historical insertion time. Their age starts here.
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT statement_timestamp();
-- Run outside a transaction so writes can continue during the index build.
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbox_unpublished ON outbox(id) INCLUDE (created_at) WHERE published_at IS NULL;
