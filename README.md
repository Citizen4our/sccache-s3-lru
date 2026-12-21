# `sccache-s3-lru`

Reverse proxy for an S3-compatible sccache backend (SeaweedFS). It tracks object access and keeps a true LRU. When the bucket passes a size limit, it deletes the least recently used objects.

The proxy forwards every request unchanged and watches the traffic. It has no TTL: eviction depends only on tracked size and `last_access`.

## How it works

- A successful `PUT` records `(key, size, now)` in a SQLite index.
- A `200` answer to `GET` or `HEAD` sets `last_access = now`. A `404` changes nothing.
- The index keeps the cached sum of object sizes and the object count.
- When the sum passes `LRU_HIGH`, the evictor deletes the oldest objects through the SeaweedFS filer until the sum reaches `LRU_LOW`.
- If `LRU_VACUUM_THRESHOLD` is set, the proxy asks the SeaweedFS master to vacuum volumes after a pass that deleted bytes.
- On startup, reconcile fills unknown objects from the filer listing with their last-modified time and removes ghost rows.

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — components, request flow, index, eviction, reconcile, concurrency, failure handling.
- [Operations](docs/OPERATIONS.md) — deployment, tuning, monitoring, manual eviction, backup, troubleshooting.

## Run

The proxy takes the public S3 port. SeaweedFS stays on the internal Compose network. Clients use the proxy endpoint, the same bucket, and the same keys as before.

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

Create the bucket once through the proxy, for example with an S3 client or `curl --aws-sigv4`. The proxy never signs requests and needs no credentials. The admin listener is unauthenticated and binds to loopback by default; keep it private.

## Configuration

Every `LRU_*` variable has a matching CLI flag, such as `--high` for `LRU_HIGH`.

| Variable | Default | Meaning |
|---|---|---|
| `LRU_LISTEN` | `0.0.0.0:8333` | S3 proxy listener address |
| `LRU_ADMIN_LISTEN` | `127.0.0.1:9100` | Admin listener address |
| `LRU_UPSTREAM` | `http://seaweed:8333` | SeaweedFS S3 endpoint |
| `LRU_FILER` | `http://seaweed:8888` | SeaweedFS filer endpoint |
| `LRU_MASTER` | none | SeaweedFS master endpoint; required for vacuum |
| `LRU_BUCKET` | `sccache` | Tracked bucket |
| `LRU_DB` | `/data/index.sqlite` | SQLite index path |
| `LRU_HIGH` | `10GiB` | Tracked size at which eviction starts |
| `LRU_LOW` | `8GiB` | Tracked size at which eviction stops |
| `LRU_BATCH` | `200` | Objects deleted per backend round |
| `LRU_INTERVAL` | `60s` | Safety sweep period |
| `LRU_VACUUM_THRESHOLD` | off | Master vacuum garbage threshold in `(0, 1]` |
| `LRU_SKIP_RECONCILE` | `false` | Skip the startup reconcile (tests only) |

`LRU_LOW` must be below `LRU_HIGH`. `LRU_BATCH` and `LRU_INTERVAL` must be greater than zero. `LRU_UPSTREAM`, `LRU_FILER`, and `LRU_MASTER` must be HTTP URLs without query or fragment; HTTPS endpoints are not supported directly. `LRU_BUCKET` must be non-empty and must not contain `/`. `LRU_VACUUM_THRESHOLD` requires `LRU_MASTER`.

## Admin API

- `GET /healthz` returns `200 ok`.
- `GET /status` returns JSON: `total_bytes`, `objects`, `high_watermark_bytes`, `low_watermark_bytes`, `index_consistent`, `reconcile` (state and counters or error), `counters` (`puts`, `touches`, `removes`, `evicted_objects`, `evicted_bytes`, `evict_errors`, `passes`), and `peak_rss_kib` (Linux only, `null` elsewhere).
- `POST /evict?target_bytes=N` runs one eviction pass and returns `{deleted_objects, deleted_bytes, errors}`. The default target is `LRU_LOW`.

## Limits

- Path-style requests only (`/<bucket>/<key>`).
- One tracked bucket (`LRU_BUCKET`).
- Multipart uploads, bucket-level calls, `CopyObject`, and requests with a query string are not tracked. A bare `x-id` query from AWS SDKs is ignored because it carries no routing meaning.
- A backend `DELETE` outside the proxy is found at the next restart (reconcile).
- An overwrite replaces the recorded size. A hit never moves `last_access` backward.
- No TTL.
- Admin endpoints are unauthenticated; bind the admin listener to loopback or protect it with a reverse proxy.

## Tests

```bash
just test   # fast unit and integration tests, no Docker
just lint   # clippy with warnings denied
just fmt    # nightly rustfmt
just e2e    # Docker E2E suite with SeaweedFS and real sccache
```

Set `E2E_KEEP=1` to keep the Compose stack after a test for debugging. `just e2e-up` and `just e2e-down` control the manual dev stack; the required port variables are `PROXY_PORT`, `ADMIN_PORT`, `SEAWEED_S3_PORT`, `SEAWEED_FILER_PORT`, and `SEAWEED_MASTER_PORT`.

## License

MIT. See `LICENSE`.
