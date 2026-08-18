# Solution

## What was broken, and why

Three bugs produced the incident.

**Duplicate records and drifting counts.** Dedup was check-then-insert (`EventExists` then `INSERT`) with no unique constraint on `events.event_id`. Concurrent redeliveries both saw “not exists,” both wrote, and both incremented `account_stats`. The in-memory cache compounded this: `Record` mutated a shared map with no write lock, and `GET /accounts/.../stats` read only that cache, so a restart reported zeros even when Postgres was correct. Writes were also not a single transaction, so a failure mid-ingest could leave a stored event with no matching stats (and a retry would skip the rest).

**Recordings never marked processed.** Recording work ran in a goroutine on the HTTP request context. After the 200, that context is canceled, so `MarkRecordingProcessed` failed. The error was discarded (`// TODO: handle`), which is why logs were empty.

**In-flight work vanished on deploy.** Shutdown stopped the HTTP server and returned. Recording goroutines were not tracked, so they died with the process. Nothing scanned `recording_processed = false` on the next boot.

## Why this dedup strategy

Idempotency is a unique constraint on `event_id` plus `INSERT ... ON CONFLICT (event_id) DO NOTHING` inside a transaction that also upserts the call and increments stats. A duplicate is a no-op and still returns 200 (the provider retries on non-2xx).

Postgres is the source of truth for events already, so a unique constraint is atomic, durable, and visible to every replica of the service. Redis `SET NX` would be a faster hot path, but a restart or eviction would forget keys and re-apply events unless Redis is treated as a cache in front of the same unique insert — extra moving parts for the same guarantee. Application-level locks have the original TOCTOU race.

The cache is no longer incremented independently. After a successful apply we write an absolute snapshot from Postgres (`ReplaceIfNewer`); on a GET miss we seed from Postgres. Recording work uses `context.Background()` (with a timeout), a wait group drained on shutdown, and `Recover` on boot for rows left unprocessed.

## At 10,000 webhooks/sec

Keep the unique constraint; it is still the correctness boundary. Move recording work to a proper queue (Postgres `LISTEN/NOTIFY` or Redis streams) with a bounded worker pool instead of unbounded goroutines. Shard `account_stats` updates or maintain them as a materialized rollup so the hot row is not a bottleneck. Serve stats from Redis with a TTL, invalidated on apply. Put a Redis `SET NX` in front of Postgres only as a load shedder, never as the only dedup. Horizontally scale ingest behind the unique index; add a dead-letter path when recording work keeps failing.
