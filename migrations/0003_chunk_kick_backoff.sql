-- Re-kick backoff: a chunk that is merely waiting in the queue must not be
-- re-published every interval. Workers heartbeat kicked_at while they work a
-- chunk; the reaper's staleness threshold doubles with every re-kick.
ALTER TABLE campaign_chunks ADD COLUMN kicks int NOT NULL DEFAULT 0;
