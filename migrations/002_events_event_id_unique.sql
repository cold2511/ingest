-- event_id is the provider's idempotency key. A unique constraint lets ingest
-- use INSERT ... ON CONFLICT so concurrent redeliveries cannot double-apply.
--
-- Compose only runs this on an empty volume; use `make reset` otherwise.
ALTER TABLE events
    ADD CONSTRAINT events_event_id_key UNIQUE (event_id);

DROP INDEX IF EXISTS idx_events_event_id;
