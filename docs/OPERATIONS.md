# Operations

This guide covers deploying, tuning, monitoring, and recovering `sccache-s3-lru`.

## Prerequisites

- Docker with the Compose plugin.
- A SeaweedFS deployment with an S3 gateway, filer HTTP API, and master HTTP API. The single-node `weed server -s3` command provides all three.
- An S3 bucket for sccache. SeaweedFS credentials and signing remain managed by SeaweedFS.
- A persistent volume for the SQLite index (`LRU_DB`, default `/data/index.sqlite`).

The proxy only needs network access to the SeaweedFS S3 endpoint and filer; master access is required only for vacuum.

## Deployment

A minimal Compose stack with SeaweedFS and the proxy:

```yaml
services:
  seaweed:
    image: chrislusf/seaweedfs:4.48
    command: ["server", "-dir=/data", "-s3", "-s3.port=8333"]
    environment:
      AWS_ACCESS_KEY_ID: sccache
      AWS_SECRET_ACCESS_KEY: sccache-local
    volumes:
      - seaweed-data:/data

  proxy:
    build: .
    environment:
      LRU_LISTEN: 0.0.0.0:8333
      LRU_ADMIN_LISTEN: 0.0.0.0:9100
      LRU_UPSTREAM: http://seaweed:8333
      LRU_FILER: http://seaweed:8888
      LRU_MASTER: http://seaweed:9333
      LRU_BUCKET: sccache
      LRU_HIGH: 10GiB
      LRU_LOW: 8GiB
      LRU_VACUUM_THRESHOLD: "0.1"
    ports:
      - "8333:8333"
      - "127.0.0.1:9100:9100"
    volumes:
      - proxy-data:/data
    depends_on:
      - seaweed

volumes:
  seaweed-data:
  proxy-data:
```

Start the stack:

```bash
docker compose up -d --build
```

Create the bucket once through the proxy endpoint with any S3 client. The proxy never creates buckets and forwards bucket-level requests untracked.

The proxy takes the public S3 port. Move SeaweedFS to an internal network address or port so clients keep using the same endpoint, bucket, and keys through the proxy.

## Tuning

| Goal | Setting |
|---|---|
| Maximum tracked cache size | Set `LRU_HIGH` and `LRU_LOW`; for example `20GiB` and `16GiB`. |
| Eviction batch size | Set `LRU_BATCH`; smaller batches check watermarks more often, larger batches reduce SQLite round trips. |
| Safety sweep period | Set `LRU_INTERVAL`; the evictor also wakes immediately when a `PUT` passes `LRU_HIGH`. |
| Disk space reclaim | Set `LRU_MASTER` and `LRU_VACUUM_THRESHOLD`. |
| Startup reconcile | Leave enabled. `LRU_SKIP_RECONCILE=true` exists for tests only. |

Limits are checked in policy code:

- `LRU_LOW` must be below `LRU_HIGH`.
- `LRU_BATCH` and `LRU_INTERVAL` must be greater than zero.
- `LRU_BUCKET` must be non-empty and must not contain `/`.
- Endpoint URLs must be HTTP URLs without query or fragment.
- `LRU_VACUUM_THRESHOLD` must be in `(0, 1]` and requires `LRU_MASTER`.

After changing environment values, recreate the proxy container:

```bash
docker compose up -d
```

### Watermarks

Eviction starts only after a successful tracked `PUT` makes the tracked size pass `LRU_HIGH`, or when the safety interval wakes the evictor above `LRU_HIGH`. A pass deletes oldest objects until tracked size is at or below `LRU_LOW`. Tracked size ignores objects not in the configured bucket and untracked request types.

### Vacuum

SeaweedFS filer `DELETE` returns before its asynchronous deletion queue removes chunks from volume files. The proxy waits a 3-second grace after a pass that deleted bytes, then calls the master vacuum endpoint with `LRU_VACUUM_THRESHOLD`. Without a configured master and threshold, the proxy never compacts volumes; disk usage can stay above tracked size until SeaweedFS runs its own vacuum.

A low threshold such as `0.1` reclaims most deleted space on the next pass. Higher thresholds compact less often.

### Index storage

The SQLite file and its WAL files live in the `proxy-data` volume. Size it for the expected number of objects; a few million rows still fit comfortably on a modest volume. The index is an LRU ledger, not object data: SeaweedFS holds all cached bytes.

## Monitoring

- `GET /healthz` on the admin listener answers `200 ok` when the admin server is up. It does not check SeaweedFS.
- `GET /status` returns JSON with:
  - `total_bytes`, `objects`, `high_watermark_bytes`, `low_watermark_bytes`;
  - `index_consistent`: cached totals match SQL;
  - `reconcile`: `pending`, `skipped`, `running`, `done` with `listed`/`added`/`pruned`, or `failed` with `error`;
  - `counters`: `puts`, `touches`, `removes`, `evicted_objects`, `evicted_bytes`, `evict_errors`, `passes`;
  - `peak_rss_kib` on Linux (`VmHWM` from `/proc/self/status`), otherwise `null`.
- Proxy logs at `RUST_LOG=info` report startup, reconcile completion/failures, upstream failures, index update errors, delete errors, and vacuum failures. Upstream request logs include the path only, not the query string.

Typical checks:

```bash
curl -s http://127.0.0.1:9100/healthz
curl -s http://127.0.0.1:9100/status
```

## Manual eviction

Trigger one pass with a target size:

```bash
curl -s -X POST 'http://127.0.0.1:9100/evict?target_bytes=0'
```

The response is `{deleted_objects, deleted_bytes, errors}`. Without `target_bytes`, the target defaults to `LRU_LOW`. The pass is serialized with background eviction and reconcile. `target_bytes=0` attempts to delete every tracked object; failed deletes remain indexed and are reported in `errors`.

## Backup, restore, and reset

Stop the proxy before copying the SQLite files so WAL state is quiescent:

```bash
docker compose stop proxy
docker compose cp proxy:/data/index.sqlite ./index.sqlite
docker compose cp proxy:/data/index.sqlite-wal ./index.sqlite-wal 2>/dev/null || true
docker compose cp proxy:/data/index.sqlite-shm ./index.sqlite-shm 2>/dev/null || true
docker compose start proxy
```

Restore the files while the proxy is stopped. Remove stale WAL and shared-memory files first so they are not replayed against the restored database:

```bash
docker compose stop proxy
docker compose run --rm --entrypoint sh proxy -c 'rm -f /data/index.sqlite /data/index.sqlite-wal /data/index.sqlite-shm'
docker compose cp ./index.sqlite proxy:/data/index.sqlite
docker compose cp ./index.sqlite-wal proxy:/data/index.sqlite-wal 2>/dev/null || true
docker compose cp ./index.sqlite-shm proxy:/data/index.sqlite-shm 2>/dev/null || true
docker compose start proxy
```

Reconcile repairs the index against the filer listing on startup. Restore all three files together from the same backup, or only `index.sqlite` after removing the stale WAL and shared-memory files.

To reset the index, stop the proxy, remove `index.sqlite`, `index.sqlite-wal`, and `index.sqlite-shm` from the data volume, and start it again. Reconcile rebuilds rows from the existing bucket, ordered by the objects' SeaweedFS modification times.

## Upgrading the proxy

```bash
docker compose build proxy
docker compose up -d proxy
```

SeaweedFS data and the proxy index volume persist across container recreation. The proxy validates configuration before binding listeners; an invalid configuration exits with code 2 and an error log.

## Troubleshooting

| Symptom | Check |
|---|---|
| `502 upstream unavailable` | Verify `LRU_UPSTREAM` and SeaweedFS S3 health from the proxy container. |
| S3 requests return `403` | Verify SeaweedFS credentials and that a client reaches the proxy with its original `Host` header. The proxy forwards `Authorization` and `x-amz-*` unchanged. |
| `objects` stays zero | Confirm requests use path style `/<LRU_BUCKET>/<key>`, have no query string other than bare `x-id` parameters, and are not `CopyObject` or multipart. |
| `reconcile.state` is `failed` | Check `LRU_FILER`, bucket existence, and SeaweedFS filer logs. The proxy retries every 5 seconds. |
| `index_consistent` is false | The index file was modified externally or corrupted. Stop the proxy, back up and reset the index file, then let reconcile rebuild it. |
| `evict_errors` rises | Check filer delete access and logs. Failed IDs stay indexed and are skipped for the rest of that pass. |
| Eviction runs but disk does not shrink | Configure `LRU_MASTER` and `LRU_VACUUM_THRESHOLD`; check SeaweedFS vacuum logs and volume garbage ratios. |
| `PUT` passes the high watermark but no eviction happens | Check `LRU_HIGH`/`LRU_LOW`, `evict_errors`, and `/status` `counters.passes`. A pass with no successful deletes ends when no progress is possible. |
| Reconcile removes rows unexpectedly | Only rows older than the reconcile scan start and absent from the filer listing are removed. Verify direct deletes outside the proxy and that `LRU_FILER` points at the same bucket. |
| Admin endpoint is reachable from other hosts | Bind `LRU_ADMIN_LISTEN` to loopback and publish the port only on `127.0.0.1`, or put an authenticating proxy in front. |

## Limits and security notes

- Requests use path-style addressing only.
- One bucket is tracked per proxy (`LRU_BUCKET`).
- Multipart uploads, bucket-level calls, `CopyObject`, and non-`x-id` query strings are not tracked.
- The proxy does not implement TLS termination and its HTTP client supports HTTP endpoint URLs only. Use a TLS terminator in front for client-facing encryption and expose SeaweedFS endpoints over trusted HTTP or a local TLS-terminating sidecar.
- The admin listener has no authentication.
- There is no TTL: an object is evicted only by size pressure or a manual `/evict` call.
