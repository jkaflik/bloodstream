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
  │  direct decode → interned StringPool + columnar SampleBatch (u32 IDs + CSR offsets)
  ▼
[Batcher & Pre-Encoder]    (single reused buffer → direct Native/RowBinary → exact-sized zstd/lz4)
  │  bounded MPMC Channel of compact compressed payloads
  ▼
[Worker Pool & Fan-out]    (N parallel HTTP/HTTPS workers with jittered retries)
  ├──► [clickhouse]        direct Native / RowBinary → zstd / bh_codec LZ4 → HTTPS :8443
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
  - Compact columnar `SampleBatch` backed by a flat interned `StringPool` (`u32` IDs + CSR-encoded attributes, zero per-sample string or `Map` allocations).
  - Single-buffer in-place batch accumulation and pre-compression with expanded-wire amplification guards, bounded MPMC queues with explicit backpressure (`429`/`503`), parallel flush workers, exponential backoff retries with jitter (`pkg/schedule`), periodic/idle heap trimming (`std.mem.trim_heap`), and graceful `SIGTERM`/`SIGINT` drain.
- **ClickHouse destination (`bs_clickhouse`)**
  - Direct ClickHouse **`Native`** (`encode_native_batch`, O(1) `LowCardinality` dictionary remapping) and **`RowBinary`** encoders, plus [BloodHouse](https://github.com/sdairs/bloodhouse) `bh_types` + `bh_codec` interop and byte-for-byte wire equivalence tests.
  - Compresses HTTP request bodies with exact-sized `zstd` (`Content-Encoding: zstd`) or ClickHouse native block framing (`bh_codec` LZ4 + CityHash128) over pooled keep-alive HTTP/HTTPS connections (`pkg/http` + `pkg/http/tls`).
  - Configurable `async_insert` and `wait_for_async_insert`.
- **Observability**
  - Native Prometheus `/metrics` endpoint (`pkg/metrics`) exposing received/written/failed samples, queue depth, in-flight flushes, batch sizes, and ClickHouse flush latency histograms.
  - `/healthz` and `/readyz` probes.

---

## AI-Agent Engineering Case Study: Profiling & Optimizing Memory

Bloodstream was designed, implemented, tested, deployed as a shadow writer, profiled, and optimized by AI coding agents — even in a brand-new, pre-alpha language with minimal training-data footprint.

The numbers below are **not** intended as a language shootout or a claim that Blood is inherently faster than Go or OpenTelemetry Collector. OpenTelemetry Collector is a mature, general-purpose observability pipeline supporting dozens of protocols, processors, and schemas, whereas Bloodstream is a single-purpose Prometheus Remote Write 2.0 writer. Rather, this is a concrete case study in **how an AI agent approaches real systems engineering**: shipping a working v1, hitting an actual production OOM, measuring heap internals instead of guessing, redesigning data layouts, catching subtle allocator traps through independent cross-model code review, and verifying the result under live traffic.

### 1. The v1 failure: immediate parity, followed by OOM

When the initial implementation (`143b93e`) was deployed to a Kubernetes cluster as a shadow `remoteWrite` target alongside an existing 2-replica OpenTelemetry Collector receiving ~14.6k samples/sec (~6,090 unique metrics), it immediately achieved row parity in ClickHouse Cloud — and then **OOMKilled at its `256 MiB` memory limit** within ~60 seconds.

### 2. Local reproduction & heap profiling

Instead of guessing or bumping container limits, the agent built a local reproduction using [`bs_chaos`](tools/bs_chaos) against a mock ClickHouse endpoint with a realistic `250 ms` RTT, then inspected live heap buckets (`heap -s`, `vmmap`):

- **Expanded string columns:** `SampleBatch` held 9 `Vec<str>` columns — exploding PRW 2.0's compact deduplicated symbol table into hundreds of thousands of heap strings and 24-byte headers per 10,000-row batch, only for the ClickHouse encoder to immediately re-deduplicate them with hash maps.
- **Multi-copy worker fan-out:** All 8 flush workers concurrently cloned `SampleBatch` into an intermediate `bh_types.Block`, serialized a multi-MB `Native` buffer, and retained both the batch and the uncompressed buffer across the entire ClickHouse HTTP RTT.
- **Uncompressed queue & allocator retention:** Up to 64 uncompressed 10k-row batches could queue in `flush_ch`, and multi-threaded `malloc`/`free` churn fragmented allocator arenas without releasing pages back to the OS.

### 3. Data-layout & pipeline redesign (`651bfdc`)

- **Interned `StringPool` (`bs_core` + `bs_prw`):** Replaced 9 `Vec<str>` columns with one contiguous UTF-8 byte buffer (`Vec<u8>`) addressed by `u32` IDs. PRW 2.0 symbols are interned once in Pass 1 and the lookup map is immediately dropped; Pass 2 decodes timeseries and samples using pure `u32` IDs and reused scratch vectors with zero per-sample string allocations.
- **Direct `Native` encoder (`bs_clickhouse`):** Added `encode_native_batch` to serialize ClickHouse `Native` wire format directly from `SampleBatch`, deduplicating `LowCardinality(String)` columns via O(1) flat `u32` remap tables (zero hash maps, zero intermediate `bh_types.Block`), verified byte-for-byte against `encode_native_block`.
- **Single-buffer pre-compressed batcher (`bs_pipeline` + `apps/bloodstream`):** Moved encoding and compression onto the single batcher thread using one reused `SampleBatch` and one reused wire scratch buffer, so `flush_ch` and all 8 HTTP workers only hold compact compressed payloads (~100 KB), paired with periodic/idle `std.mem.trim_heap()` and `MALLOC_ARENA_MAX=2` in [`Dockerfile`](Dockerfile).

### 4. Catch from independent cross-model review

Before redeploying, an independent cross-model code review inspected Blood's standard library and caught a subtle allocation trap: `std.compress.zstd.compress` pre-allocates its output `Vec<u8>` to `raw.len() + (raw.len() >> 7) + 64` and returns it without shrinking, meaning every ~100 KB queued payload still retained a multi-megabyte backing allocation under backpressure. The review also flagged cross-request expanded-wire amplification in the accumulator and Pass 1 symbol-table memory bounds.

Copying compressed outputs into exact-sized vectors (`shrink_bytes_exact`), flushing on `expanded_bytes()` before appending, and bounding retained vector/map capacities dropped local 5-wave `250 ms` RTT peak footprint from **207 MiB down to a flat 32 MiB plateau** (86/86 tests passing).

### 5. Live shadow-write observation

After redeploying `651bfdc` to the same live ~14.6k samples/sec Kubernetes shadow stream (keeping the `256 MiB` limit):

| Metric (~14.6k samples/sec real PRW 2.0 stream) | Initial Bloodstream v1 (`143b93e`) | Optimized Bloodstream (`651bfdc`, 1 pod) | Existing OTel Collector (2 pods, general-purpose) |
|---|---:|---:|---:|
| **Memory (RSS)** | OOMKilled at `256 MiB` | **18 – 20 MiB** | `578 – 794 MiB` total (`~200–495 MiB`/pod) |
| **CPU** | `~69m` before OOM | **22m – 23m** | `137m – 196m` total |
| **ClickHouse row parity (105 s PRW window)** | Partial (restarts) | **1,440,876 rows** (6,092 metrics) | **1,440,854 rows** (6,091 metrics) |
| **Steady-state errors / drops / 429s** | OOM crash loop | **0 / 0 / 0** (~10.9 B/sample on wire) | — |

The key takeaway is methodological: **good systems engineering still comes down to data layout, ownership lifetimes, allocator behavior, profiling real workloads, and adversarial review — and an AI agent can execute that entire loop end-to-end.**

---

## Workspace Layout

| Path | Description |
|---|---|
| `packages/bs_core` | Shared columnar `SampleBatch` and `LogBatch`, interned `StringPool`, `Sink` trait, error and stats types (`caps: []`). |
| `packages/bs_prw` | Prometheus Remote Write 2.0 Snappy + Protobuf decoder (`caps: []`). |
| `packages/bs_otel` | CRI container log tailer, Kubernetes pod metadata enricher, `journald` JSON receiver, and OTLP/HTTP `/v1/logs` protobuf decoder. |
| `packages/bs_spool` | Durable, crash-safe FIFO disk spool with atomic `fsync` segments and bounded byte quota. |
| `packages/bs_pipeline` | Batcher, bounded channel queue, worker pool, retry loop, and Prometheus metrics. |
| `packages/bs_clickhouse` | ClickHouse HTTP destination (`Native` + `RowBinary`, `zstd` / `bh_codec` LZ4) for `otel_metrics_gauge` and `otel_logs` v2. |
| `apps/bloodstream-prw` | Prometheus Remote Write 2.0 router/writer binary (`ghcr.io/jkaflik/bloodstream-prw`, alias `ghcr.io/jkaflik/bloodstream`). |
| `apps/bloodstream-otel` | Lightweight OpenTelemetry log agent & OTLP/HTTP receiver binary (`ghcr.io/jkaflik/bloodstream-otel`). |
| `tools/bs_chaos` | Deterministic PRW 2.0 fuzz, backpressure, and live load/chaos driver. |

---

## Configuration

Bloodstream ships two binaries:

- **`bloodstream-prw`** (`ghcr.io/jkaflik/bloodstream-prw`, legacy alias `ghcr.io/jkaflik/bloodstream`): Prometheus Remote Write 2.0 router/writer. Reads an optional TOML configuration file (`--config path/to/config.toml` or `BLOODSTREAM_CONFIG`) and allows overriding any setting via environment variables (recommended for secrets).
- **`bloodstream-otel`** (`ghcr.io/jkaflik/bloodstream-otel`): Lightweight OpenTelemetry log agent & OTLP/HTTP `POST /v1/logs` receiver targeting ClickHouse's standard 15-column `otel_logs` v2 schema with a durable `fsync` disk spool. Configured via environment variables (`BLOODSTREAM_CLICKHOUSE_*`, `BLOODSTREAM_STATE_DIR`, `BLOODSTREAM_SPOOL_MAX_BYTES`, `BLOODSTREAM_FILELOG_ENABLED`, `BLOODSTREAM_JOURNALD_ENABLED`, `BLOODSTREAM_K8S_ENABLED`, `K8S_NODE_NAME`, `BLOODSTREAM_START_AT=end|beginning`). For receiver-only non-root deployments, set `BLOODSTREAM_FILELOG_ENABLED=false`, `BLOODSTREAM_JOURNALD_ENABLED=false`, and `BLOODSTREAM_K8S_ENABLED=false`. For Kubernetes DaemonSet collection, mount `/var/log/pods` (ro), `/` at `/host` (ro, for `chroot /host /usr/bin/journalctl`), a persistent hostPath for `BLOODSTREAM_STATE_DIR`, and grant a ServiceAccount `pods: get, list, watch` RBAC.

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
