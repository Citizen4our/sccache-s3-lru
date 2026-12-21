# Architecture

`sccache-s3-lru` is a single Rust service with two HTTP listeners and a SQLite index. The proxy listener forwards S3 traffic to SeaweedFS and observes it. The admin listener exposes health, status, and manual eviction. A background evictor and a startup reconcile task update the same index.

## Components

| Module | Responsibility |
|---|---|
| `src/main.rs` | Parses configuration, validates it, installs logging, handles SIGINT/SIGTERM, and runs the application. |
| `src/app.rs` | Binds both listeners, starts reconcile and eviction tasks, runs graceful shutdown, and joins all tasks. |
| `src/config.rs` | Defines `Config`, CLI/env parsing, defaults, and validation rules. |
| `src/state.rs` | Builds shared `AppState`: HTTP client, backend client, index, metrics, evictor, and reconciler. |
| `src/key.rs` | Parses and validates request paths and storage IDs, and builds percent-encoded filer paths. |
| `src/index.rs` | Owns the SQLite connection, schema, cached totals, index mutations, LRU queries, and per-key locks. |
| `src/backend.rs` | Defines the `Backend` trait and the SeaweedFS `FilerClient` for list, delete, and vacuum calls. |
| `src/evictor.rs` | Implements eviction passes, watermark settings, the wake/timer loop, and optional vacuum. |
| `src/reconcile.rs` | Implements startup listing reconciliation, ghost pruning, retry loop, and reconcile status. |
| `src/proxy.rs` | Implements the streaming reverse proxy, tracking gates, and index hooks. |
| `src/admin.rs` | Implements `/healthz`, `/status`, and `POST /evict`. |
| `src/metrics.rs` | Holds atomic counters and serializes status snapshots. |
| `src/testing.rs` | Provides in-memory `FakeBackend` and HTTP `MockFiler` test doubles. |

## Runtime shape

```text
                          +--------------------------+
  S3 client  -----------> | proxy listener (:8333)   | ------------> SeaweedFS S3
  (sccache)   unchanged   | src/proxy.rs             |   unchanged    (LRU_UPSTREAM)
                          +------------+-------------+
                                       |
                          observe PUT / GET / HEAD / DELETE
                                       |
                                       v
                          +--------------------------+
                          | SQLite LRU index         |
                          | src/index.rs             |
                          +------+-------------+-----+
                                 ^             ^
                 oldest / remove |             | upsert / prune
                                 |             |
             +-------------------+             +-------------------+
             |                                                   |
  +----------+-----------+                            +----------+----------+
  | Evictor task         |                            | Reconcile task      |
  | src/evictor.rs       |                            | src/reconcile.rs    |
  +----------+-----------+                            +----------+----------+
             | delete / vacuum                                   | list
             v                                                   v
        SeaweedFS filer / master --------------------------> SeaweedFS filer

  Admin client ----------> admin listener (:9100)  /healthz /status /evict
```

Both listeners run on the same tokio runtime. Reconcile and eviction share an async mutex so a reconcile scan never races an eviction pass. Proxy traffic can continue during either operation.

## Request path

1. `proxy::forward()` splits the incoming request into parts and body.
2. It computes the forward URL from the configured upstream plus the original `path_and_query` unchanged.
3. It removes hop-by-hop headers (`connection`, `keep-alive`, `proxy-authenticate`, `proxy-authorization`, `te`, `trailer`, `transfer-encoding`, `upgrade`). All other request headers stay, including `Host`, `Authorization`, `Content-Length`, and `x-amz-*`.
4. The request is trackable when the path is `/<LRU_BUCKET>/<key>` and `ObjectKey` validation passes, the query string is absent or carries only bare `x-id` parameters, and there is no `x-amz-copy-source` header.
5. For a trackable `PUT` or `DELETE`, the proxy takes a per-key async lock before the upstream call. The evictor takes the same lock around its delete decision and backend delete. This serializes mutations of one key while leaving different keys independent.
6. For `PUT`, `POST`, and `PATCH`, the body is streamed through `reqwest::Body::wrap_stream()` and every chunk is counted. Other methods send no request body.
7. If the upstream call fails, the proxy returns `502` and records nothing.
8. After the upstream response status is known, the proxy updates the index on the blocking pool:
   - `PUT` with a 2xx status records `(key, size, now)`. The size is `x-amz-decoded-content-length` when present, otherwise the streamed byte count.
   - `GET` or `HEAD` with status `200` sets `last_access = max(last_access, now)`.
   - `DELETE` with a 2xx status removes the row.
   - Everything else leaves the index unchanged.
9. After a recorded `PUT`, the new total is compared with `LRU_HIGH`. If it is above, the evictor is notified.
10. The proxy streams the upstream response body back to the client on the blocking-safe response path and removes hop-by-hop response headers. All other response headers and the status pass through.

The proxy does not buffer request or response bodies. It never signs requests and never needs S3 credentials.

## Index

`src/index.rs` owns one SQLite connection plus cached `total` and `count`. The schema lives in `src/schema.sql`:

```sql
CREATE TABLE IF NOT EXISTS objects (
    key         TEXT PRIMARY KEY,
    size        INTEGER NOT NULL,
    last_access INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS objects_lru ON objects (last_access, key);
```

- `key` is `bucket/object-key`.
- `size` is stored in bytes.
- `last_access` is nanoseconds since the Unix epoch.
- `open()` enables `journal_mode=WAL` and `synchronous=NORMAL`.
- `record_put()` runs its read and upsert in one transaction and adjusts the cached totals.
- `touch()` uses `MAX(last_access, now)` so time never moves backward.
- `remove` deletes one row with `RETURNING size` and updates totals.
- `is_unchanged()` checks that a row still has the expected `last_access` before eviction deletes it.
- `oldest()` selects `ORDER BY last_access ASC, key ASC LIMIT ?`, filtering a caller-provided skip set.
- `upsert_if_absent()` inserts reconcile rows without overwriting existing rows.
- `prune_missing()` removes rows older than a cutoff that are not in the seen set. It uses one transaction.
- `verify_totals()` compares cached totals against `SUM(size)` and `COUNT(*)`.

All async callers run index operations through `spawn_blocking()` so SQLite never blocks a tokio worker. `Index` also owns a map of per-key async mutexes keyed by storage ID. Locks are weak references and disappear when unused.

## Eviction

The evictor uses two watermarks:

- `LRU_HIGH`: eviction starts when tracked bytes are above this value.
- `LRU_LOW`: eviction target passed to a pass.
- `LRU_BATCH`: number of oldest rows fetched per round.
- `LRU_INTERVAL`: safety sweep period.

A pass runs `run_pass()` until total tracked bytes are at or below the target:

1. Read the current total. Stop when it is at or below the target.
2. Select up to `LRU_BATCH` oldest rows, skipping IDs that failed earlier in this pass.
3. For each candidate, stop the round when the target is reached.
4. Take the per-key lock and re-check `is_unchanged()` against the selected `last_access`. If the row changed (a hit or overwrite), keep it for now.
5. Parse the storage ID into an `ObjectKey`, call `backend.delete()`, then remove the index row.
6. On a backend error, count the error and add the ID to the pass skip set. On an index error, log and count the error and skip the ID. A round with no progress ends the pass.
7. Update metrics (`passes`, `evicted_objects`, `evicted_bytes`, `evict_errors`).

When a pass deleted bytes and `vacuum_threshold` is configured, the pass sleeps for the vacuum grace period before calling `backend.vacuum(threshold)`. The default grace is 3 seconds because the SeaweedFS filer answers `DELETE` before its asynchronous deletion queue removes chunks from volumes.

`Evictor::run()` waits on three events: shutdown, a notify from a `PUT` over the high watermark, or the safety interval. After wake-up it checks the total and runs a pass to `LRU_LOW` when above `LRU_HIGH`. `Evictor::pass` holds the shared pass lock, so manual `/evict` calls and background passes never overlap.

`POST /evict?target_bytes=N` runs a pass on a spawned task that the handler awaits. A disconnected admin client cannot cancel a half-finished pass.

## Reconcile

Reconcile aligns the index with the bucket contents at startup:

1. Record a scan-start timestamp.
2. List every object in the tracked bucket through the filer listing API.
3. For each listed object, insert it only if the ID is unknown, using the backend modification time as `last_access`.
4. Remove rows older than the scan-start timestamp that were not seen in the listing. Rows written during the scan have newer timestamps and stay.

The filer listing walks directories recursively, skips dot-prefixed directories, and follows `lastFileName` paging while `ShouldDisplayLoadMore` is true. A missing bucket directory is treated as empty.

`Reconciler` owns the status behind a mutex and reports one of `pending`, `skipped`, `running`, `done {listed, added, pruned}`, or `failed {error}`. `run_until_done()` retries failed scans every 5 seconds. Each scan holds the same pass lock as eviction, so a scan cannot resurrect a just-evicted row.

## Backend client

`FilerClient` talks to the SeaweedFS filer and master HTTP APIs:

| Operation | Request | Result mapping |
|---|---|---|
| List page | `GET /buckets/<bucket>/<dir>/?limit=N&lastFileName=...` with `Accept: application/json` | `404` means missing directory; `2xx` decodes `Entries`, `LastFileName`, `ShouldDisplayLoadMore` |
| Delete object | `DELETE /buckets/<bucket>/<encoded key>` | `204`/`200` means `Deleted`; `404` means `AlreadyGone`; other statuses are errors |
| Vacuum | `GET <master>/vol/vacuum?garbageThreshold=<t>` | `2xx` is success; other statuses are errors |

Filer listing entries have `FullPath`, `Mtime` (RFC 3339), `FileSize`, and `Mode`. Bit 31 of `Mode` marks a directory. Path segments are percent-encoded when building filer paths. List and delete requests use a 30-second timeout; vacuum uses a 300-second timeout.

The `Backend` trait exists so the evictor and reconcile tests can use `FakeBackend`, while HTTP behavior is tested with `MockFiler` and Docker E2E against real SeaweedFS.

## Concurrency and shutdown

- Index operations and `/proc` status reads run on tokio's blocking pool.
- Per-key async locks serialize proxy `PUT`/`DELETE` with eviction for the same key.
- The evictor pass lock is shared with reconcile scans.
- Metrics are atomic counters read by `/status` snapshots.
- `app::run()` installs a watch channel for shutdown. The signal task sets it, both listeners stop accepting and finish in-flight requests, then evictor, reconcile, and signal tasks are joined.
- The HTTP client uses redirect policy `none`, a 5-second connect timeout, and no total timeout so long streams are not cut off. Filer calls set their own timeouts.
- Graceful shutdown lets SQLite WAL recover committed rows on next start.

## Failure handling

| Failure | Behavior |
|---|---|
| Upstream S3 unreachable | Proxy returns `502`, records nothing. |
| Upstream returns non-2xx | Proxy passes status and body through unchanged; no index mutation. |
| Index update error | Logged; client response is unchanged. |
| Filer delete error | Object stays indexed; error counted; ID skipped for the rest of the pass. |
| Filer list error during reconcile | Status becomes `failed` with error text and retries every 5 seconds. |
| Vacuum request error | Logged; eviction result still returned. |
| Invalid configuration | `main` logs the error and exits with code 2. |
| Non-Linux host | `peak_rss_kib` is `null`. |

## Security and trust boundaries

- The proxy runs unsigned. SeaweedFS verifies SigV4 itself because `Host`, `Authorization`, and `x-amz-*` headers are forwarded untouched.
- Path parsing rejects empty segments, `.`, `..`, NUL bytes, and non-UTF-8 decoded keys before any filer path is built.
- Upstream request logs include the path only; query strings are omitted so presigned parameters are not logged.
- The admin listener is unauthenticated. It binds to `127.0.0.1` by default; expose it only on a trusted network or behind an authenticating proxy.
- Only path-style requests are tracked. Other buckets, bucket-level calls, multipart/copy operations, and non-`x-id` query strings pass through untracked.

## Tests

- Unit tests cover config validation, key parsing, index accounting and recovery, backend listing/deletion/vacuum, evictor passes and loops, reconcile retries, metrics, and test doubles.
- `tests/proxy_it.rs` runs an in-process proxy and admin server against a mock S3 upstream. It covers header and body passthrough, SigV4 header preservation, streaming, tracking rules, LRU updates, admin endpoints, and eviction wake-up.
- `tests/e2e/` is a Docker Compose suite with SeaweedFS, the proxy image, and a real sccache 0.22.0 client. It covers stack boot, transparency, signatures, large PUT streaming and peak RSS, LRU order, overwrite, restart and SIGKILL recovery, reconcile at scale and after outages, parallel traffic, dead backend recovery, mid-upload kill, vacuum disk reclaim and control, and real sccache hit/miss behavior.

See [Operations](OPERATIONS.md) for deployment and runbook procedures.
