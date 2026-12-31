# Multiple Destinations, Remote Write 2.0 Export & Fan-Out

`bloodstream-scraper` supports writing typed metrics (`bs_core.TypedMetricBatch`) to:
- **ClickHouse only** (`global.sink: clickhouse`, default)
- **Prometheus Remote Write 2.0 only** (`global.sink: none` + one or more `remote_write` entries)
- **Simultaneous fan-out** (`global.sink: clickhouse` + one or more `remote_write` entries)

## Isolation & Bounded Overflow Behavior

Every enabled destination owns an **independent**:
- Bounded ingest queue (`queue_size`, `1..=4096` batches)
- Batch accumulator (`batch_max_rows`, `batch_max_bytes`, `batch_flush_interval`)
- Worker pool (`workers`, `1..=256`)
- Exponential-backoff retry policy (`retry_max_attempts`, `retry_initial`, `retry_max`)

When a scrape (or target-removal staleness batch) completes, `bs_pipeline.fanout_metric_batch` delivers the batch to every enabled destination via **non-blocking `try_send`**:
- Single-destination configs move the batch directly with zero cloning.
- Multi-destination configs freeze the batch once and fan out independent clones to each destination.
- If Destination A's bounded queue is full (for example during a slow network link or sustained outage), Destination A drops the incoming batch, increments `bloodstream_dest_dropped_samples_total{sink="<name>"}` and `bloodstream_dropped_samples_total`, and **never blocks or stalls Destination B**.
- As soon as Destination A recovers and drains its queue, delivery resumes automatically with bounded memory throughout the outage.

## Prometheus Remote Write 2.0 Exporter

Each `remote_write` destination encodes `bs_core.TypedMetricBatch` into official Snappy-compressed `io.prometheus.write.v2.Request` protobuf payloads:
- Headers:
  - `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`
  - `Content-Encoding: snappy`
  - `X-Prometheus-Remote-Write-Version: 2.0.0`
  - Optional Bearer token/file, Basic auth/file, and custom headers (e.g. `X-Scope-OrgID`)
- All 5 metric tables are preserved:
  - Gauges → `GAUGE` samples (`StaleNaN` when `FLAG_NO_RECORDED_VALUE` is set)
  - Sums → `COUNTER` (monotonic) or `GAUGE` (non-monotonic) samples with `start_timestamp`
  - Classic histograms → `_bucket` (cumulative counts + `+Inf`), `_sum`/`_gsum`, and `_count`/`_gcount` series with `HISTOGRAM`/`GAUGEHISTOGRAM` metadata
  - Exponential histograms → PRW 2.0 native `Histogram` messages (`scale`, `zero_count`, sparse `BucketSpan`s + zigzag deltas, OTel `offset + 1`)
  - Summaries → `quantile`, `_sum`, and `_count` series with `SUMMARY` metadata
- Retry policy: retries transient transport/timeout errors (including transient TLS handshake/close errors) and HTTP `408`, `425`, `429`, and `5xx` with jittered exponential backoff; fails fast without retry on permanent `4xx` responses (`400`, `401`, `403`, `404`, `413`, `415`). Responses returning `2xx` other than `202` with no `X-Prometheus-Remote-Write-*-Written` headers are treated as permanent `415` (incompatible PRW 1.0 receiver) per the PRW 2.0 specification.
- **Compatibility notes:**
  - Outbound HTTPS uses `tls.awslc` (TLS 1.3).
  - Classic histograms are exported as PRW 2.0 float-sample `_bucket`/`_sum`/`_count` series (with `HISTOGRAM` metadata) for broad compatibility with Prometheus/Mimir/ClickHouse receivers rather than custom-bucket native histograms (`schema = -53`).
  - Native exponential histogram `zero_threshold` is not preserved in `TypedMetricBatch` (matching ClickHouse's `otel_metrics_exponential_histogram` schema).

## Per-Destination Observability (`/metrics`)

- `bloodstream_written_samples_total{sink}` — rows successfully written per destination
- `bloodstream_failed_samples_total{sink}` — rows failed after exhausting retries per destination
- `bloodstream_dest_dropped_samples_total{sink}` — rows dropped due to bounded queue overflow or shutdown per destination
- `bloodstream_dest_queue_size{sink}` — current ingest queue depth per destination
- `bloodstream_dest_retries_total{sink}` — retry attempts per destination
- `bloodstream_bytes_sent_total{sink}` — compressed payload bytes sent per destination
- `bloodstream_flush_duration_seconds{sink}` — per-destination flush latency histogram
