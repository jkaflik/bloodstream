<div align="center">

![Bloodstream](docs/assets/hero.jpg)

# Bloodstream

Experimental **Prometheus Remote Write 2.0** multi-destination metrics router and writer implemented in 100% pure [Blood](https://github.com/anomalyco/blood) — zero FFI, zero `unsafe`.

ClickHouse support is powered by columnar types and block compression framing from [BloodHouse](https://github.com/sdairs/bloodhouse) (`bh_types`, `bh_codec`).

</div>

> **Experimental / Pre-alpha:** Blood and its TLS stack (`pkg/tls`, `pkg/http/tls`) are pre-alpha and unaudited. Use Bloodstream for experiments, benchmarks, and shadow-write evaluation rather than mission-critical production traffic.

---

## Why Bloodstream?

Traditional collectors translate Prometheus Remote Write payloads into rich per-datapoint object graphs in memory before serializing them to a destination format. Under bursty load or slow upstream writes, memory usage climbs quickly.

Bloodstream takes a flat, columnar approach:

```text
Prometheus (Remote Write 2.0, Snappy + Protobuf)
  │  POST /api/v1/write
  ▼
[Ingest HTTP/1.1 Server]   (pkg/http + pkg/snappy + pkg/proto)
  │  direct decode → compact columnar SampleBatch (CSR attribute arrays)
  ▼
[Pipeline & Fan-out]       (batcher → bounded MPMC Channel → N worker tasks)
  ├──► [clickhouse]        bh_types.Block → Native/RowBinary → zstd/bh_codec → HTTPS :8443
  ├──► [noop]              benchmarking / dry-run sink
  └──► [future sinks]      pluggable Sink trait (Parquet/S3, PRW forwarder, OTLP, …)
```

---

## Features

- **Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`)**
  - Raw Snappy block decompression with bounded output caps (`pkg/snappy`).
  - Symbol-table interning (`symbols` + `labels_refs`), sample timestamps, metadata (`help`, `unit`), created timestamps, and Prometheus stale-NaN (`0x7ff0000000000002`) handling.
  - Spec-compliant response headers: `X-Prometheus-Remote-Write-Samples-Written`, `X-Prometheus-Remote-Write-Histograms-Written`, `X-Prometheus-Remote-Write-Exemplars-Written` (histograms and exemplars are currently reported as `0` written while float samples are persisted).
- **Pluggable multi-destination pipeline (`bs_core` + `bs_pipeline`)**
  - Compact columnar `SampleBatch` with CSR-encoded attributes (zero per-sample `Map` allocations).
  - Configurable row/byte/time batching, bounded MPMC queue with explicit backpressure (`429`/`503`), parallel flush workers, exponential backoff retries with jitter (`pkg/schedule`), and graceful `SIGTERM`/`SIGINT` drain.
- **ClickHouse destination (`bs_clickhouse`)**
  - Uses [BloodHouse](https://github.com/sdairs/bloodhouse) `bh_types` + `bh_codec` to emit ClickHouse **`Native`** (columnar) or **`RowBinary`** payloads directly into OpenTelemetry-compatible `otel_metrics_gauge` tables.
  - Compresses HTTP request bodies with `zstd` (`Content-Encoding: zstd`) or ClickHouse native block framing (`bh_codec` LZ4 + CityHash128) over pooled keep-alive HTTP/HTTPS connections (`pkg/http` + `pkg/http/tls`).
  - Configurable `async_insert` and `wait_for_async_insert`.
- **Observability**
  - Native Prometheus `/metrics` endpoint (`pkg/metrics`) exposing received/written/failed samples, queue depth, in-flight flushes, batch sizes, and ClickHouse flush latency histograms.
  - `/healthz` and `/readyz` probes.

---

## Workspace Layout

| Path | Description |
|---|---|
| `packages/bs_core` | Shared columnar `SampleBatch`, `Sink` trait, error and stats types (`caps: []`). |
| `packages/bs_prw` | Prometheus Remote Write 2.0 Snappy + Protobuf decoder (`caps: []`). |
| `packages/bs_pipeline` | Batcher, bounded channel queue, worker pool, retry loop, and Prometheus metrics. |
| `packages/bs_clickhouse` | ClickHouse HTTP destination built on `sdairs/bloodhouse` (`bh_types`, `bh_codec`). |
| `apps/bloodstream` | Executable server, TOML + environment configuration, HTTP routing, and graceful shutdown. |

---

## Configuration

Bloodstream reads an optional TOML configuration file (`--config path/to/config.toml` or `BLOODSTREAM_CONFIG`) and allows overriding any setting via environment variables (recommended for secrets).

See [`config.example.toml`](config.example.toml) for a full example.

Key environment variables:

| Variable | Default | Description |
|---|---|---|
| `BLOODSTREAM_LISTEN_PORT` | `9090` | HTTP listen port (`/api/v1/write`, `/metrics`, `/healthz`, `/readyz`). |
| `BLOODSTREAM_LISTEN_ADDR` | `0.0.0.0` | IPv4 listen address. |
| `BLOODSTREAM_SINK` | `clickhouse` | Active destination: `clickhouse` or `noop`. |
| `BLOODSTREAM_CLICKHOUSE_URL` | `http://localhost:8123` | ClickHouse HTTP/HTTPS endpoint URL. |
| `BLOODSTREAM_CLICKHOUSE_DATABASE` | `default` | Target ClickHouse database. |
| `BLOODSTREAM_CLICKHOUSE_TABLE` | `otel_metrics_gauge` | Target ClickHouse table. |
| `BLOODSTREAM_CLICKHOUSE_USER` | `default` | ClickHouse username (`X-ClickHouse-User`). |
| `BLOODSTREAM_CLICKHOUSE_PASSWORD` | `""` | ClickHouse password (`X-ClickHouse-Key`). |
| `BLOODSTREAM_CLICKHOUSE_FORMAT` | `Native` | Wire format: `Native` or `RowBinary`. |
| `BLOODSTREAM_CLICKHOUSE_COMPRESSION` | `zstd` | Request compression: `zstd`, `lz4`, or `none`. |
| `BLOODSTREAM_CLICKHOUSE_ASYNC_INSERT` | `true` | Send `async_insert=1` query parameter. |
| `BLOODSTREAM_CLICKHOUSE_WAIT_FOR_ASYNC_INSERT` | `true` | Send `wait_for_async_insert=1` (set `false` for fire-and-forget). |
| `BLOODSTREAM_SCOPE_NAME` | `bloodstream` | Value written to `ScopeName`. |
| `BLOODSTREAM_WORKERS` | `8` | Concurrent ClickHouse flush workers. |
| `BLOODSTREAM_QUEUE_SIZE` | `64` | Maximum queued batches before returning `429`/`503`. |
| `BLOODSTREAM_BATCH_MAX_ROWS` | `10000` | Flush batch once this many samples are accumulated. |
| `BLOODSTREAM_BATCH_FLUSH_MS` | `2000` | Maximum wait before flushing a partial batch. |
| `BLOODSTREAM_TIMEOUT_MS` | `15000` | Per-request ClickHouse HTTP timeout in milliseconds. |
| `BLOODSTREAM_ALLOW_PRIVATE_IPS` | `false` | Allow connecting to RFC1918 / loopback destination IPs (useful for local ClickHouse or BloodHouse). |

---

## Building and Running

Requires [Blood `0.0.25`](https://github.com/anomalyco/blood/releases/tag/v0.0.25) and Clang 16+.

```sh
blood pkg lock
blood check
blood test
blood lint
blood build bloodstream.main --release -o bloodstream
./bloodstream --config config.example.toml
```

### Docker

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to GHCR on push to `main`:

```sh
docker run --rm -p 9090:9090 \
  -e BLOODSTREAM_SINK=noop \
  ghcr.io/jkaflik/bloodstream:latest
```

---

## License

MIT
