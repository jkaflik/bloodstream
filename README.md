<div align="center">

![Bloodstream](docs/assets/hero.jpg)

# Bloodstream

Experimental, high-efficiency telemetry ingestion suite for **ClickHouse** implemented in [Blood](https://github.com/anomalyco/blood) — zero `unsafe`, with TLS 1.3 backed by statically linked AWS-LC (`tls.awslc`).

Ships three purpose-built binaries targeting OpenTelemetry ClickHouse schemas directly:
- **`bloodstream-prw`** — Prometheus Remote Write 2.0 metrics writer (`otel_metrics_gauge`)
- **`bloodstream-otel`** — Kubernetes node log collector (CRI `filelog` + `journald` + K8s pod enrichment) and OTLP/HTTP `/v1/logs` receiver with a durable `fsync` disk spool (`otel_logs` v2)
- **`bloodstream-metrics`** — programmable, columnar OTLP/gRPC (`:4317`) and OTLP/HTTP (`:4318` `/v1/metrics`) ingestion engine with 5 typed OTel tables (including `ExponentialHistogram`), declarative transforms, transactional stateful cumulative-to-delta conversion, schema-driven ClickHouse table projection, and a durable multi-route `fsync` disk spool

ClickHouse wire encoding and block compression framing interoperate with [BloodHouse](https://github.com/sdairs/bloodhouse) (`bh_types`, `bh_codec`).

</div>

> **Experimental / Pre-alpha:** Blood and its TLS bindings (`pkg/tls`, `pkg/tls/awslc`) are pre-alpha and unaudited. Use Bloodstream for experiments, benchmarks, and shadow-write evaluation rather than mission-critical production traffic.

---

## Architecture

Traditional general-purpose collectors decode incoming telemetry into rich per-record object graphs in memory before serializing to ClickHouse. Under bursty load or slow upstream writes, heap usage climbs rapidly.

Bloodstream uses flat, columnar batches backed by interned string pools and encodes directly to compressed ClickHouse wire blocks:

```text
  bloodstream-prw (:9090)          bloodstream-otel (:4318)             bloodstream-metrics (:4317 / :4318)
  ───────────────────────────────  ───────────────────────────────────  ─────────────────────────────────────
  Prometheus Remote Write 2.0      CRI /var/log/pods + K8s Pod Meta     OTLP/gRPC MetricsService.Export (:4317)
    POST /api/v1/write             systemd journald (JSON + cursor)     OTLP/HTTP POST /v1/metrics (:4318)
    (Snappy + Protobuf)            OTLP/HTTP POST /v1/logs (gzip/zstd)    (Protobuf, identity/gzip/zstd)
                 │                                  │                                    ▼
                 ▼                                  ▼                   Interned StringPool + MetricBatch
  Interned StringPool              Interned StringPool                  (Gauge / Sum / Histogram /
    + SampleBatch                    + LogBatch                           ExponentialHistogram / Summary)
    (u32 IDs + CSR offsets)          (u32 IDs + CSR attribute maps)                      │
                 │                                  │                                    ▼
                 ▼                                  ▼                   [[pipeline]] bs_transform + Delta
  Single-Buffer Native/RowBinary   Single-Buffer Native Encoder         + bs_projection (bh_types.Block)
    Pre-Encoder (zstd / LZ4)         (zstd / LZ4)                                        │
                 │                                  │                                    ▼
                 ▼                                  ▼                   Single-Buffer Native Encoder
  Bounded Channel + Worker Pool    Durable fsync Disk Spool               (typed OTel + projected tables)
    (jittered retries,               (bs_spool) + Delivery Workers                       │
     backpressure)                                  │                                    ▼
                 │                                  │                   Multi-Route fsync Disk Spool
                 │                                  │                     (bs_spool.MultiSpool)
                 │                                  │                     + Per-Route Backoff Workers
                 └──────────────────────────────────┴────────────────────────────────────┘
                                                    ▼
                                  ClickHouse HTTP/HTTPS (:8123 / :8443)
           otel_metrics_{gauge,sum,histogram,exponential_histogram,summary}  •  custom tables
                                               otel_logs
```

---

## Features

### `bloodstream-prw` — Prometheus Remote Write 2.0 Metrics Writer

- **PRW 2.0 (`io.prometheus.write.v2.Request`)**
  - Raw Snappy block decompression with bounded output caps (`pkg/snappy`).
  - Two-pass symbol-table interning (`symbols` + `labels_refs`), timestamps, metadata (`help`, `unit`), created timestamps, and Prometheus stale-NaN (`0x7ff0000000000002`) handling.
  - Spec-compliant response headers (`X-Prometheus-Remote-Write-Samples-Written`, `...-Histograms-Written`, `...-Exemplars-Written`).
- **Flat columnar pipeline (`bs_core` + `bs_pipeline`)**
  - Compact `SampleBatch` backed by a flat interned `StringPool` (`u32` IDs + CSR-encoded attributes).
  - Single-buffer pre-encoding and exact-sized compression on the batcher thread, bounded MPMC queues with explicit backpressure (`429`/`503`), parallel flush workers, jittered exponential backoff retries (`pkg/schedule`), periodic/idle `std.mem.trim_heap()`, and graceful `SIGTERM`/`SIGINT` drain.
  - Optional `noop` sink for dry-run and benchmarking.

### `bloodstream-otel` — Kubernetes Log Agent & OTLP/HTTP Receiver

- **Three native log sources (`bs_otel`)**
  - **CRI Container Filelog:** Rotation- and truncation-safe `/var/log/pods` tailer with inode/device tracking, per-stream (`stdout`/`stderr`) partial-line reassembly (`P`/`F` tags), round-robin per-poll memory budgets, and atomic checkpoints committed only after spool durability.
  - **Kubernetes Pod Metadata Enrichment:** Direct HTTPS node-scoped pod cache (`spec.nodeName`, ServiceAccount bearer token + pinned CA bundle) injecting `k8s.*`, `container.image.*`, workload owner, `service.name`, and bounded pod labels/annotations.
  - **systemd `journald`:** Streaming JSON collection via `journalctl` (direct or `chroot /host`) with isolated child environment (no credential inheritance) and durable `--after-cursor` checkpoints.
  - **OTLP/HTTP `POST /v1/logs`:** Protobuf `ExportLogsServiceRequest` decoder (`gzip` / `zstd` / identity) with bounded admission memory and deterministic JSON serialization of complex `AnyValue` arrays/kvlists.
- **Durable crash-safe FIFO disk spool (`bs_spool`)**
  - Pre-compressed ClickHouse `Native` segments written atomically via temp file + `fsync` + rename + directory `fsync` (`<seq>_<records>_<comp>.chz`), outside the spool mutex.
  - OTLP `/v1/logs` returns HTTP `200` only after durable spool persistence (`503` when full); `filelog` and `journald` checkpoints advance only after segment commit.
  - Bounded disk quota with `block_on_overflow` backpressure; network, TLS, auth, and `5xx` errors retain segments on disk with interruptible exponential backoff (`400`/`413`/`415`/`422` poison payloads are isolated).

### `bloodstream-metrics` — Programmable OTLP/gRPC & OTLP/HTTP Metrics Ingestion Engine

- **OTLP/gRPC (`:4317`) & OTLP/HTTP `POST /v1/metrics` (`:4318`) (`bs_otel` + `bs_core.MetricBatch`)**
  - Protobuf `ExportMetricsServiceRequest` decoder supporting `identity`, `gzip`, and `zstd` request encodings over HTTP and `identity`/`gzip` over gRPC (`opentelemetry.proto.collector.metrics.v1.MetricsService/Export`), with bounded decompression and admission memory limits.
  - Typed columnar `MetricBatch` covering `Gauge`, `Sum` (preserving exact `Int64` above `2^53` alongside `Float64`), `Histogram`, `ExponentialHistogram`, and `Summary`.
- **Default 5-table typed OTel routing**
  - When no `[[pipeline]]` is defined (or for pipelines without `[pipeline.projection]`), metrics route directly to `otel_metrics_gauge`, `otel_metrics_sum`, `otel_metrics_histogram`, `otel_metrics_exponential_histogram`, and `otel_metrics_summary`.
- **Declarative `[[pipeline]]` transforms & stateful delta conversion (`bs_transform`)**
  - Pre-compiled per-pipeline filters (`include_metrics`, `exclude_metrics`, `include_kinds`, `drop_zero_values`, `require_attrs`, `drop_if_attrs`), exact/prefix metric renames, and conditional attribute rules (`set`, `copy`, `delete`, compiled `replace_regex`/`extract_regex`, `lowercase`, `uppercase`).
  - Transactional stateful `DeltaConverter` for cumulative-to-delta `Sum` conversion: bounded keyed `std.SecureMap` series state, lossless `BSD1` checkpoint serialization, exact `Int64` deltas, monotonic counter reset detection vs non-monotonic signed deltas, and staged patches (`convert_batch_staged` / `apply_patch`) so `503` spool retries cause zero state mutation.
- **Schema-driven ClickHouse projection (`bs_projection`)**
  - Compiles declarative TOML column expressions (`[[pipeline.projection.column]]`) into typed ASTs evaluated into `bh_types.Block` for Native encoding into arbitrary ClickHouse tables.
  - Configurable atomic per-row error policies (`drop_row` or `default_value`).
- **Durable multi-route FIFO `fsync` disk spool (`bs_spool.MultiSpool`)**
  - Isolated per-route spool subdirectories sharing a global byte quota (with optional per-route sub-quota) and atomic all-or-nothing multi-route reservation/commit before returning HTTP `200` (`503` when full, `413` when oversized).
  - Round-robin delivery workers apply per-route exponential backoff so a failing destination route never blocks healthy routes; segment unlinking runs outside the spool mutex with deferred-unlink retry.

### Direct ClickHouse Integration (`bs_clickhouse`)

- Direct ClickHouse **`Native`** (`encode_native_batch` / `encode_native_log_batch`, O(1) `LowCardinality` dictionary remapping) and **`RowBinary`** encoders targeting standard 12-column `otel_metrics_gauge` and 15-column `otel_logs` v2 schemas (`TimestampTime` populated by ClickHouse default).
- Typed OTLP metric table encoders (`otel_metrics_gauge`, `otel_metrics_sum`, `otel_metrics_histogram`, `otel_metrics_exponential_histogram`, `otel_metrics_summary`) plus generic arbitrary-schema `Native` encoding from `bh_types.Block` projections.
- Exact-sized `zstd` (`Content-Encoding: zstd`) or ClickHouse native block framing (`bh_codec` LZ4 + CityHash128) over pooled keep-alive HTTP/HTTPS connections (`pkg/http` + `pkg/http/tls`).
- Configurable `async_insert` and `wait_for_async_insert`.

### Observability

- Native Prometheus `/metrics` endpoint (`pkg/metrics`) exposing received/written/failed counters, queue/spool bytes and segments, batch sizes, and ClickHouse flush latency histograms.
- `/healthz` and `/readyz` probes on all three binaries.

---

## AI-Agent Engineering Case Study: Profiling & Optimizing Memory

Bloodstream was designed, implemented, tested, deployed as a shadow writer, profiled, and optimized by AI coding agents — even in a brand-new, pre-alpha language with minimal training-data footprint.

The numbers below are **not** intended as a language shootout or a claim that Blood is inherently faster than Go or OpenTelemetry Collector. OpenTelemetry Collector is a mature, general-purpose observability pipeline supporting dozens of protocols, processors, and schemas, whereas `bloodstream-prw` is a purpose-built Prometheus Remote Write 2.0 writer for ClickHouse. Rather, this is a concrete case study in **how an AI agent approaches real systems engineering**: shipping a working v1, hitting an actual production OOM, measuring heap internals instead of guessing, redesigning data layouts, catching subtle allocator traps through independent cross-model code review, and verifying the result under live traffic.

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
- **Single-buffer pre-compressed batcher (`bs_pipeline` + `apps/bloodstream-prw`):** Moved encoding and compression onto the single batcher thread using one reused `SampleBatch` and one reused wire scratch buffer, so `flush_ch` and all 8 HTTP workers only hold compact compressed payloads (~100 KB), paired with periodic/idle `std.mem.trim_heap()` and `MALLOC_ARENA_MAX=2` in [`Dockerfile`](Dockerfile).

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

### 6. Full OpenTelemetry Collector replacement (6-node Kubernetes cluster)

After `bloodstream-prw` replaced the metrics collector in production, `bloodstream-otel` was deployed as a shadow DaemonSet across a 6-node mixed-architecture Kubernetes cluster (3× `amd64`, 2× ARMv8.2 Cortex-A76, 1× ARMv8.0 Cortex-A72) collecting CRI `/var/log/pods`, Kubernetes pod metadata, and `systemd-journald` into ClickHouse Cloud with a 512 MiB durable `fsync` disk spool.

- **ARMv8.0 portability catch:** Blood `0.0.25` defaults `aarch64-unknown-linux-gnu` to `+v8.2a,+dotprod,+lse`, which ran cleanly on Cortex-A76 nodes but immediately hit `SIGILL` (exit 132) on the ARMv8.0 Cortex-A72 node. Targeting `BLOOD_CPU=generic` for `arm64` (and `x86-64-v2` for `amd64`) in [`Dockerfile`](Dockerfile) resolved it across all architectures.
- **Exact shadow parity:** Over a simultaneous 60-second production window across all running nodes, `bloodstream-otel` matched `otel-ds` **5,429 / 5,429 rows (100.00%)** — exact parity on both `journald` (1,133 / 1,133) and CRI `filelog` (4,296 / 4,296) with nanosecond-identical latest timestamps and zero spool/delivery errors.
- **Production cutover results (entire cluster telemetry ingestion):**

| Layer (6-node K3s cluster) | Previous OTel Collector Contrib | Bloodstream (100% pure Blood) | Reduction |
|---|---:|---:|---:|
| **Log DaemonSet RAM (6 nodes)** | `912 MiB` (`97–269 MiB`/node) | **`42 MiB`** (`5–9 MiB`/node) | **21.7× less RAM** |
| **Log DaemonSet CPU (6 nodes)** | `420m` (`32m–154m`/node) | **`103m`** (`10m–27m`/node) | **4.1× less CPU** |
| **Metrics Deployment RAM (2 pods)** | `578–794 MiB` | **`29 MiB`** (`13–16 MiB`/pod) | **~23× less RAM** |
| **Combined cluster telemetry (8 pods)** | `~1.5 – 1.7 GiB` RAM / `~560–620m` CPU | **`71 MiB` RAM / `149m` CPU** | **~22× less RAM, ~4× less CPU** |

### 7. Second-wave optimization sprint (`blood bench` + adversarial review)

Following the production cutover, a 20-track parallel optimization audit targeted every remaining hot path across `bs_core`, `bs_prw`, `bs_otel`, `bs_clickhouse`, `bs_spool`, and compiler codegen (`--lto thin`), verified with `blood bench` and a follow-up independent cross-model review:

- **Flat open-addressed `StringPool` (`bs_core`):** Replaced `std.Map<str, u32>` with a flat power-of-two `slots: Vec<u32>` table indexing directly into `bytes`/`offsets` (FNV-1a fast path for `<32 B` keys, `xxh64` for long strings) — zero duplicate heap key allocations and single-probe interning.
- **Zero-churn `EncodeScratch` & `Native` fast paths (`bs_clickhouse`):** Reused `zstd.CompressScratch` (`compress_with_scratch_into`), `lz4.CompressScratch`, `remap`, and `dict_ids` across batches; removed the temporary `col_indices` vector; added single-key `dict_len == 1` and `<128` 1-byte varuint fast paths; pre-built `PreparedInsert` URLs per worker.
- **Zero-alloc parsers & syscall reduction (`bs_otel`, `bs_spool`, `bs_prw`):** Cached per-`TrackedFile` K8s resource attributes + `LogBatch.push_log_ids`, `stat`-before-`open` quiet-file fast path (preserving same-inode `copytruncate` detection), throttled directory scans (`scan_interval=8`), `&resourceVersion=0` watch-cache K8s reads with unchanged-RV skip, zero-alloc UTC RFC3339Nano `CriDateCache`, single-pass `journald` JSON scanning, lock-free spool segment unlinking outside the mutex with quota-preserving deferred-unlink retries, and O(N log N) spool recovery sort.

| `blood bench` micro-benchmark (`-O3`) | Before (`ns/iter`) | After (`ns/iter`) | Speedup | Instructions |
|---|---:|---:|---:|---:|
| `bs_otel.bench_parse_journald_line_500` | `73,243` | **`37,700`** | **1.94×** | `-60.3%` |
| `bs_otel.bench_parse_cri_line_500` | `10,512` | **`6,155`** | **1.71×** | `-27.3%` |
| `bs_clickhouse.bench_encode_and_compress_samples_zstd_1k` | `143,251` | **`87,813`** | **1.63×** | `-25.1%` |
| `bs_clickhouse.bench_encode_and_compress_logs_zstd_500` | `85,175` | **`56,967`** | **1.50×** | `-17.2%` |
| `bs_otel.bench_decode_otlp_logs_200` | `46,999` | **`34,751`** | **1.35×** | `-39.8%` |
| `bs_clickhouse.bench_encode_native_logs_500` | `29,497` | **`23,553`** | **1.25×** | `-29.6%` |
| `bs_clickhouse.bench_encode_native_samples_1k` | `50,641` | **`40,171`** | **1.26×** | `-24.9%` |
| `bs_core.bench_string_pool_intern_1k` | `14,212` | **`12,804`** | **1.11×** | `-17.6%` |

The key takeaway is methodological: **good systems engineering still comes down to data layout, ownership lifetimes, allocator behavior, profiling real workloads, and adversarial review — and an AI agent can execute that entire loop end-to-end.**

---

## Workspace Layout

| Path | Description |
|---|---|
| `packages/bs_core` | Shared columnar `SampleBatch`, `LogBatch`, and typed `MetricBatch` (`Gauge`, `Sum`, `Histogram`, `ExponentialHistogram`, `Summary`), interned `StringPool`, `Sink` trait, error and stats types (`caps: []`). |
| `packages/bs_prw` | Prometheus Remote Write 2.0 Snappy + Protobuf decoder (`caps: []`). |
| `packages/bs_otel` | CRI container log tailer, Kubernetes pod metadata enricher, `journald` JSON receiver, OTLP/HTTP `/v1/logs` protobuf decoder, and OTLP/gRPC + OTLP/HTTP `/v1/metrics` protobuf decoder. |
| `packages/bs_transform` | Declarative metric filtering, renames, compiled attribute rules, and transactional stateful cumulative-to-delta converter (`BSD1` checkpoints) for `MetricBatch` (`caps: []`). |
| `packages/bs_projection` | Schema-driven projection of typed `MetricBatch` rows into arbitrary ClickHouse `bh_types.Block` tables with TOML column expressions and atomic error policies (`caps: []`). |
| `packages/bs_spool` | Durable, crash-safe FIFO disk spool (`Spool` and multi-route `MultiSpool`) with atomic `fsync` segments, shared global quota, and optional per-route sub-quotas. |
| `packages/bs_pipeline` | Batcher, bounded channel queue, worker pool, retry loop, and Prometheus metrics. |
| `packages/bs_clickhouse` | ClickHouse HTTP destination (`Native` + `RowBinary`, `zstd` / `bh_codec` LZ4) for `otel_metrics_{gauge,sum,histogram,exponential_histogram,summary}`, `otel_logs` v2, and arbitrary-schema `bh_types.Block` projections. |
| `apps/bloodstream-prw` | Prometheus Remote Write 2.0 metrics writer (`ghcr.io/jkaflik/bloodstream-prw`, legacy alias `ghcr.io/jkaflik/bloodstream`). |
| `apps/bloodstream-otel` | OpenTelemetry log agent & OTLP/HTTP receiver (`ghcr.io/jkaflik/bloodstream-otel`). |
| `apps/bloodstream-metrics` | Programmable OTLP/gRPC (`:4317`) and OTLP/HTTP (`:4318` `/v1/metrics`) ingestion engine (`ghcr.io/jkaflik/bloodstream-metrics`). |
| `config.metrics.example.toml` | Example TOML configuration for `bloodstream-metrics` (server, spool, ClickHouse tables, `[[pipeline]]` transforms, delta conversion, and projection). |
| `tools/bs_chaos` | Deterministic PRW 2.0, OTLP/HTTP (`--mode otlp-metrics`), and OTLP/gRPC (`--mode otlp-grpc`) fuzz, backpressure, and live load/chaos driver. |

---

## Configuration

### `bloodstream-prw`

Reads an optional TOML configuration file (`--config path/to/config.toml` or `BLOODSTREAM_CONFIG`) and allows overriding any setting via environment variables (recommended for secrets). See [`config.example.toml`](config.example.toml) for a full example.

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
| `BLOODSTREAM_ALLOW_PRIVATE_IPS` | `false` | Allow RFC1918 / loopback destination IPs (for local ClickHouse or BloodHouse). |

### `bloodstream-otel`

Configured entirely via environment variables.

| Variable | Default | Description |
|---|---|---|
| `BLOODSTREAM_LISTEN_PORT` | `4318` | HTTP listen port (`POST /v1/logs`, `/metrics`, `/healthz`, `/readyz`). |
| `BLOODSTREAM_LISTEN_ADDR` | `0.0.0.0` | IPv4 listen address. |
| `BLOODSTREAM_NODE_NAME` / `K8S_NODE_NAME` | `""` | Kubernetes node name (required when `BLOODSTREAM_K8S_ENABLED=true`). |
| `BLOODSTREAM_STATE_DIR` | `/var/lib/bloodstream-otel` | Persistent directory for disk spool segments, filelog checkpoints, and journald cursor. |
| `BLOODSTREAM_SPOOL_MAX_BYTES` | `536870912` | Durable disk spool quota in bytes (512 MiB default). |
| `BLOODSTREAM_FILELOG_ENABLED` | `true` | Tail CRI container logs under `BLOODSTREAM_PODS_LOG_DIR`. |
| `BLOODSTREAM_PODS_LOG_DIR` | `/var/log/pods` | Directory containing Kubernetes pod logs. |
| `BLOODSTREAM_START_AT` | `end` | Initial read position (`end` or `beginning`) when no checkpoint/cursor exists. |
| `BLOODSTREAM_JOURNALD_ENABLED` | `true` | Stream host `systemd` journal entries via `journalctl`. |
| `BLOODSTREAM_JOURNALD_ROOT` | `/host` | Host root mount for `chroot <root> <journalctl>` (empty runs `journalctl` directly). |
| `BLOODSTREAM_JOURNALD_DIR` | `/var/log/journal` | Journal directory passed to `journalctl -D`. |
| `BLOODSTREAM_JOURNALCTL_PATH` | `/usr/bin/journalctl` | Path to `journalctl` binary inside `BLOODSTREAM_JOURNALD_ROOT`. |
| `BLOODSTREAM_K8S_ENABLED` | `true` | Enrich pod logs via node-scoped Kubernetes API queries. |
| `BLOODSTREAM_K8S_API_URL` | `https://kubernetes.default.svc` | HTTPS Kubernetes API server URL. |
| `BLOODSTREAM_K8S_REFRESH_SECS` | `30` | Pod metadata cache refresh interval in seconds. |
| `BLOODSTREAM_CLICKHOUSE_URL` | `http://localhost:8123` | ClickHouse HTTP/HTTPS endpoint URL. |
| `BLOODSTREAM_CLICKHOUSE_DATABASE` | `default` | Target ClickHouse database. |
| `BLOODSTREAM_CLICKHOUSE_TABLE` | `otel_logs` | Target ClickHouse table (standard 15-column `otel_logs` v2 schema). |
| `BLOODSTREAM_CLICKHOUSE_USER` | `default` | ClickHouse username (`X-ClickHouse-User`). |
| `BLOODSTREAM_CLICKHOUSE_PASSWORD` | `""` | ClickHouse password (`X-ClickHouse-Key`). |
| `BLOODSTREAM_CLICKHOUSE_COMPRESSION` | `zstd` | Request compression: `zstd`, `lz4`, or `none`. |
| `BLOODSTREAM_CLICKHOUSE_ASYNC_INSERT` | `true` | Send `async_insert=1` query parameter. |
| `BLOODSTREAM_CLICKHOUSE_WAIT_FOR_ASYNC_INSERT` | `true` | Send `wait_for_async_insert=1`. |
| `BLOODSTREAM_ALLOW_PRIVATE_IPS` | `false` | Allow RFC1918 / loopback destination IPs (required when pointing at local ClickHouse). |
| `BLOODSTREAM_WORKERS` | `2` | Concurrent ClickHouse spool delivery workers. |
| `BLOODSTREAM_BATCH_MAX_ROWS` | `5000` | Maximum log records per spool segment. |
| `BLOODSTREAM_BATCH_MAX_BYTES` | `1048576` | Maximum expanded bytes per spool segment (1 MiB default). |
| `BLOODSTREAM_BATCH_FLUSH_MS` | `1000` | Maximum wait before flushing a partial log batch to disk. |
| `BLOODSTREAM_TIMEOUT_MS` | `15000` | Per-request ClickHouse HTTP timeout in milliseconds. |
| `BLOODSTREAM_DRAIN_MS` | `10000` | Graceful shutdown drain budget in milliseconds. |

**Deployment modes for `bloodstream-otel`:**
- **Kubernetes DaemonSet (node log collector):** Mount `/var/log/pods` (`readOnly`), host `/` at `/host` (`readOnly`, for `chroot /host /usr/bin/journalctl`), a persistent `hostPath` at `BLOODSTREAM_STATE_DIR`, inject `K8S_NODE_NAME` from `spec.nodeName`, and grant a ServiceAccount `pods: get, list, watch` RBAC.
- **Standalone OTLP/HTTP receiver (non-root):** Set `BLOODSTREAM_FILELOG_ENABLED=false`, `BLOODSTREAM_JOURNALD_ENABLED=false`, `BLOODSTREAM_K8S_ENABLED=false`, mount a writable volume at `BLOODSTREAM_STATE_DIR`, and run as an unprivileged user.

### `bloodstream-metrics`

Reads an optional TOML configuration file (`--config path/to/config.toml` or `BLOODSTREAM_CONFIG`) and allows overriding runtime settings via `BLOODSTREAM_*` environment variables (recommended for secrets). See [`config.metrics.example.toml`](config.metrics.example.toml) for a full example covering `[server]`, `[spool]`, `[clickhouse]`, and declarative `[[pipeline]]` sections (`[pipeline.filter]`, `[[pipeline.rename]]`, `[[pipeline.attr_rule]]`, `[pipeline.delta]`, `[pipeline.projection]`, and `[[pipeline.projection.column]]`).

| Variable | Default | Description |
|---|---|---|
| `BLOODSTREAM_CONFIG` | `""` | Path to TOML configuration file (overridden by `--config <path>`). |
| `BLOODSTREAM_LISTEN_ADDR` | `0.0.0.0` | IPv4 listen address (`[server].addr`). |
| `BLOODSTREAM_LISTEN_PORT` | `4318` | HTTP listen port (`POST /v1/metrics`, `/metrics`, `/healthz`, `/readyz`; `[server].port`). |
| `BLOODSTREAM_GRPC_ENABLED` | `true` | Enable the OTLP/gRPC `MetricsService.Export` listener (`[server].grpc_enabled`). |
| `BLOODSTREAM_GRPC_PORT` | `4317` | OTLP/gRPC listen port (must differ from `port`; `[server].grpc_port`). |
| `BLOODSTREAM_GRPC_MAX_CONNS` | `128` | Maximum concurrent OTLP/gRPC connections (`1..=4096`; `[server].grpc_max_conns`). |
| `BLOODSTREAM_MAX_BODY_BYTES` | `16777216` | Maximum request body size in bytes (`1024..=67108864`; `[server].max_body_bytes`). |
| `BLOODSTREAM_DRAIN_MS` | `10000` | Graceful shutdown drain budget in milliseconds (`[server].drain_ms`). |
| `BLOODSTREAM_STATE_DIR` | `/var/lib/bloodstream-metrics` | Persistent directory for multi-route disk spool segments and delta checkpoints (`[spool].state_dir`). |
| `BLOODSTREAM_SPOOL_MAX_BYTES` | `536870912` | Shared global durable disk spool quota in bytes (512 MiB default; `[spool].max_bytes`). |
| `BLOODSTREAM_SPOOL_PER_ROUTE_MAX_BYTES` | `0` | Optional per-route spool byte cap (`0` shares the global `max_bytes`; `[spool].per_route_max_bytes`). |
| `BLOODSTREAM_CLICKHOUSE_URL` | `http://localhost:8123` | ClickHouse HTTP/HTTPS endpoint URL (`[clickhouse].url`). |
| `BLOODSTREAM_CLICKHOUSE_DATABASE` | `default` | Target ClickHouse database (`[clickhouse].database`). |
| `BLOODSTREAM_CLICKHOUSE_USER` | `default` | ClickHouse username (`X-ClickHouse-User`; `[clickhouse].username`). |
| `BLOODSTREAM_CLICKHOUSE_PASSWORD` | `""` | ClickHouse password (`X-ClickHouse-Key`; `[clickhouse].password`). |
| `BLOODSTREAM_CLICKHOUSE_COMPRESSION` | `zstd` | Request compression: `zstd`, `lz4`, or `none` (`[clickhouse].compression`). |
| `BLOODSTREAM_CLICKHOUSE_ASYNC_INSERT` | `true` | Send `async_insert=1` query parameter (`[clickhouse].async_insert`). |
| `BLOODSTREAM_CLICKHOUSE_WAIT_FOR_ASYNC_INSERT` | `true` | Send `wait_for_async_insert=1` (`[clickhouse].wait_for_async_insert`). |
| `BLOODSTREAM_TIMEOUT_MS` | `15000` | Per-request ClickHouse HTTP timeout in milliseconds (`[clickhouse].timeout_ms`). |
| `BLOODSTREAM_ALLOW_PRIVATE_IPS` | `false` | Allow RFC1918 / loopback destination IPs (required for local ClickHouse; `[clickhouse].allow_private_ips`). |
| `BLOODSTREAM_WORKERS` | `2` | Concurrent round-robin ClickHouse spool delivery workers (`1..=64`; `[clickhouse].workers`). |

Default typed OTel table names are configured under `[clickhouse]` in TOML (`otel_gauge_table = "otel_metrics_gauge"`, `otel_sum_table = "otel_metrics_sum"`, `otel_histogram_table = "otel_metrics_histogram"`, `otel_exp_histogram_table = "otel_metrics_exponential_histogram"`, `otel_summary_table = "otel_metrics_summary"`). When `allow_private_ips` is `false`, `clickhouse.url` must not target loopback addresses and must use `https://` whenever `password` is set.

---

## Building and Running

Requires [Blood `0.0.28`](https://github.com/anomalyco/blood/releases/tag/v0.0.28) and Clang 16+.

```sh
blood pkg lock
blood check
blood test
blood lint

# Build Prometheus Remote Write 2.0 writer
blood build bloodstream.main --release -o bloodstream-prw
./bloodstream-prw --config config.example.toml

# Build OpenTelemetry log agent & OTLP/HTTP receiver
blood build bloodstream_otel.main --release -o bloodstream-otel
BLOODSTREAM_FILELOG_ENABLED=false \
BLOODSTREAM_JOURNALD_ENABLED=false \
BLOODSTREAM_K8S_ENABLED=false \
BLOODSTREAM_ALLOW_PRIVATE_IPS=true \
BLOODSTREAM_STATE_DIR=/tmp/bloodstream-otel \
  ./bloodstream-otel

# Build OTLP/gRPC & OTLP/HTTP metrics ingestion engine
blood build bloodstream_metrics.main --release -o bloodstream-metrics
BLOODSTREAM_ALLOW_PRIVATE_IPS=true \
BLOODSTREAM_STATE_DIR=/tmp/bloodstream-metrics \
  ./bloodstream-metrics --config config.metrics.example.toml
```

### Chaos & Integration Testing

```sh
# Build and run the live OTLP/HTTP metrics chaos driver (valid + hostile payloads)
blood build bs_chaos.main --release -o bs_chaos
./bs_chaos --mode otlp-metrics --url http://127.0.0.1:4318/v1/metrics \
  --workers 4 --requests 200 --fault-pct 25

# Run the live OTLP/gRPC metrics chaos driver (:4317)
./bs_chaos --mode otlp-grpc --url http://127.0.0.1:4317 \
  --workers 6 --requests 150 --fault-pct 30

# Run the real ClickHouse container E2E, chaos, and SIGKILL crash-recovery suite (5 scenarios)
./tests/integration/run_clickhouse_e2e.sh
```

### Docker

Multi-arch images (`linux/amd64`, `linux/arm64`) are published to GHCR on push to `main`:

```sh
# Prometheus Remote Write 2.0 writer (also tagged as ghcr.io/jkaflik/bloodstream:latest)
docker run --rm -p 9090:9090 \
  -e BLOODSTREAM_SINK=noop \
  ghcr.io/jkaflik/bloodstream-prw:latest

# Standalone OTLP/HTTP log receiver
docker run --rm -p 4318:4318 \
  -e BLOODSTREAM_FILELOG_ENABLED=false \
  -e BLOODSTREAM_JOURNALD_ENABLED=false \
  -e BLOODSTREAM_K8S_ENABLED=false \
  -e BLOODSTREAM_CLICKHOUSE_URL=https://your-clickhouse-host:8443 \
  -e BLOODSTREAM_CLICKHOUSE_USER=otel \
  -e BLOODSTREAM_CLICKHOUSE_PASSWORD=secret \
  ghcr.io/jkaflik/bloodstream-otel:latest

# Programmable OTLP/gRPC & OTLP/HTTP metrics ingestion engine
docker run --rm -p 4317:4317 -p 4318:4318 \
  -v "$PWD/config.metrics.example.toml:/etc/bloodstream/config.toml:ro" \
  -e BLOODSTREAM_CONFIG=/etc/bloodstream/config.toml \
  -e BLOODSTREAM_CLICKHOUSE_URL=https://your-clickhouse-host:8443 \
  -e BLOODSTREAM_CLICKHOUSE_USER=otel \
  -e BLOODSTREAM_CLICKHOUSE_PASSWORD=secret \
  ghcr.io/jkaflik/bloodstream-metrics:latest
```

---

## License

MIT
