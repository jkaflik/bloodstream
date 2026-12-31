# Typed Metrics Ingestion & Mapping

Bloodstream preserves metric types end-to-end across both ingestion paths — native Prometheus / OpenMetrics scraping (`bloodstream-scraper`) and Prometheus Remote Write 2.0 (`bloodstream-prw`) — using a shared columnar batch representation (`bs_core.TypedMetricBatch`) that maps directly to the five OpenTelemetry ClickHouse metric tables.

## ClickHouse 5-Table Mapping & DDL

Create all five OpenTelemetry metric tables before running typed mode using [clickhouse-ddl.sql](./clickhouse-ddl.sql).

| Source Metric Type | ClickHouse Table | Semantics |
| --- | --- | --- |
| `gauge` | `otel_metrics_gauge` | Preserves `Value`, `TimeUnix`, `MetricDescription`, `MetricUnit`, and `Flags`. |
| `counter` | `otel_metrics_sum` | Sets `AggregationTemporality = 2` (Cumulative), `IsMonotonic = true`, and preserves `StartTimeUnix` when known (`_created`, PRW `start_timestamp` / legacy `created_timestamp`, or reset tracking). |
| Classic `histogram` / `gaugehistogram` | `otel_metrics_histogram` | Converts Prometheus cumulative bucket counts into OTel per-bucket `BucketCounts` (`len == ExplicitBounds.len + 1`), preserves sorted `ExplicitBounds`, `Count`, `Sum`, `Min = 0.0`, `Max = 0.0`, and `StartTimeUnix`. `histogram` uses `AggregationTemporality = 2` (Cumulative); `gaugehistogram` uses `0` (Unspecified) and accepts `_gsum`/`_gcount` as well as `_sum`/`_count`. |
| Native `histogram` (PRW 2.0) | `otel_metrics_exponential_histogram` | Converts compatible integer schemas (`-4 <= schema <= 8`) into `Scale`, `ZeroCount`, `PositiveOffset`/`PositiveBucketCounts`, `NegativeOffset`/`NegativeBucketCounts`, `Count`, and `Sum`. |
| `summary` | `otel_metrics_summary` | Preserves sorted `ValueAtQuantiles.Quantile`, `ValueAtQuantiles.Value`, `Count`, `Sum`, and `StartTimeUnix`. |
| `info` / `stateset` | `otel_metrics_gauge` | Mapped to gauge rows per OpenTelemetry Prometheus compatibility specification, preserving `# HELP` and `# UNIT`. |
| `unknown` / `untyped` | `otel_metrics_gauge` | Emitted as gauge rows by default (`include_untyped_as_gauge: true`); when `include_untyped_as_gauge: false` is configured on a scrape job, Prometheus `untyped` samples are skipped and counted in `bloodstream_scrape_unsupported_metrics_total{type="untyped"}`. |

### Table Name Derivation & `bloodstream-prw` Rollout Compatibility

When `clickhouse.table` ends with `_gauge` (for example the default `otel_metrics_gauge`), Bloodstream derives the remaining four table names by replacing `_gauge` with `_sum`, `_histogram`, `_exponential_histogram`, and `_summary`. Otherwise those suffixes are appended directly to `clickhouse.table`. Every derived table name is validated as a safe SQL identifier at startup.

**Migrating existing `bloodstream-prw` deployments:** Existing deployments that only created `otel_metrics_gauge` and query counters from that table can pass `--gauge-only` (or `BLOODSTREAM_GAUGE_ONLY=true` / `gauge_only = true` in TOML) to retain legacy gauge-only routing until [clickhouse-ddl.sql](./clickhouse-ddl.sql) has been applied and dashboards have been updated.

## Classic Histogram Reconstruction

Classic Prometheus / OpenMetrics histograms are exposed as separate `_bucket` (carrying the `le` label), `_sum` / `_gsum`, `_count` / `_gcount`, and optional `_created` series. Bloodstream reconstructs one OTel histogram data point per unique `(family_name, full_label_set_excluding_le, effective_timestamp)`:

1. Finite `le` bounds are parsed as `f64` and sorted in ascending order using an O(n log n) sort (capped at 1,024 buckets per group and 128 labels per series).
2. Cumulative bucket counts are converted to per-bucket deltas using the running cumulative maximum so non-monotonic exporter dips (e.g. `[5, 3, 7]`) produce `[5, 0, 2]` and per-bucket totals never exceed `Count`:
   - `prev_max = 0`
   - For each finite bound with cumulative count `c`: `delta = max(0, c - prev_max)`, `prev_max = max(prev_max, c)`
   - Final overflow bucket (`+Inf`): `max(0, inf_count - prev_max)`
3. Invariant: `BucketCounts.len() == ExplicitBounds.len() + 1` for every emitted non-stale histogram row. Stale histogram markers emit empty `BucketCounts = []`, `ExplicitBounds = []`, `Count = 0`, `Sum = StaleNaN`, and `Flags = 1`.
4. `Min` and `Max` are set to `0.0` (Prometheus classic histograms do not carry min/max). Missing `_sum` defaults to `0.0`.

### Cross-Request PRW 2.0 Assembly

Because Prometheus Remote Write shards series across HTTP requests (`max_samples_per_send`), `_bucket`, `_sum`, `_count`, and `quantile` series belonging to the same classic histogram or summary frequently arrive in separate `POST /api/v1/write` requests. `bloodstream-prw` stages classic fragments in a bounded, single-threaded `ClassicFamilyAssembler` inside the batcher (keyed by `(family_name, canonical labels, timestamp)`) across the batch flush window before reconstructing complete rows on flush or shutdown.

PRW 2.0 response headers follow the Prometheus Remote Write 2.0 contract:
- `X-Prometheus-Remote-Write-Samples-Written`: total accepted input scalar samples (including classic histogram/summary input series).
- `X-Prometheus-Remote-Write-Histograms-Written`: total accepted native histograms (not double-counted in samples).
- `X-Prometheus-Remote-Write-Exemplars-Written`: `0` (exemplars are currently counted for observability and not written to ClickHouse `Exemplars.*` columns).

### Incomplete Histogram Family Handling

- **Missing `+Inf` bucket, `_count` present:** Bloodstream synthesizes the overflow bucket using `_count`, increments `incomplete_families`, and emits the reconstructed row.
- **Missing `_count`, `+Inf` bucket present:** `Count` is derived from the `+Inf` bucket count (and `incomplete_families` is incremented if `_sum` is also missing).
- **Zero buckets (e.g., `_sum`/`_count` only, or missing both `+Inf` and `_count`):** The incomplete family is skipped rather than emitting a malformed histogram row, and `incomplete_families` is incremented explicitly.

## Summary Reconstruction

Summary series are grouped by `(family_name, full_label_set_excluding_quantile, effective_timestamp)`:

1. Quantile samples (`quantile` label) are parsed and sorted ascending by quantile value (capped at 1,024 quantiles per group).
2. `_sum`, `_count`, and optional `_created` are attached to the matching series. Missing `_sum` defaults to `0.0`.
3. **Incomplete summaries:** If `_count` is missing, `incomplete_families` is incremented, the row is emitted with `Count = 0` when quantiles or `_sum` are present, and cumulative count reset tracking is skipped for that scrape so intermittent `_count` does not cause false resets. Empty groups with no quantiles, `_count`, or `_sum` are skipped and counted in `incomplete_families`.

## Counter Resets, Start Times & Staleness

### Start Times & Counter Resets

- **Explicit start time:** OpenMetrics `_created` companion samples and PRW 2.0 `Sample.start_timestamp` (field 3) / `Histogram.start_timestamp` (field 17) / legacy `TimeSeries.created_timestamp` (field 6) populate `StartTimeUnix` directly (OpenMetrics `_created` series are consumed for metadata and not emitted as separate gauge/sum rows).
- **Stateful reset detection (scraper):** When no explicit `_created` timestamp is provided, `TargetScrapeState` tracks per-target series keyed by `(table_kind, metric_name, effective_job, effective_instance, sorted_labels)` with interned per-family metadata and a strict per-target byte cap (`16 MiB` default):
  - On first observation, `StartTimeUnix` is initialized to the sample timestamp.
  - On subsequent scrapes with monotonic non-decreasing values (`new >= prev`), the prior `StartTimeUnix` is preserved.
  - On a decrease (`new < prev`), Bloodstream records a counter reset (`bloodstream_scrape_counter_resets_total`), updates `StartTimeUnix` to the new sample timestamp, and emits the reset value.
  - Across a brief target outage (`Up -> Down -> Up`), reset state is retained for a bounded tombstone grace window (2 scrape cycles) after emitting the staleness marker, so a single failed scrape does not trigger false counter resets when the target recovers.

### Staleness Semantics

- **PRW 2.0 `StaleNaN`:** Any sample or histogram carrying the canonical Prometheus `StaleNaN` IEEE-754 bit pattern (`0x7ff0000000000002`) sets `Flags = 1` (`DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`) and preserves the `StaleNaN` sentinel value.
- **Scraper series disappearance:** When a previously active series disappears on a subsequent successful scrape, Bloodstream emits one staleness marker row in the corresponding typed table (`Flags = 1`, `StaleNaN` sentinel value) at the scrape timestamp.
- **Target failure (`Up -> Down`):** When a previously healthy target fails to scrape, Bloodstream emits staleness markers once for all tracked active series of that target. Persistently failing targets do not emit duplicate staleness markers on subsequent intervals. If the downstream ingest queue is full and drops the batch, the emitted staleness markers are automatically re-armed for the next cycle.

## Native Histogram Compatibility & Fallback (PRW 2.0)

PRW 2.0 native histograms (`TimeSeries.histograms`) are translated to `otel_metrics_exponential_histogram`:

- **Compatible schemas:** Integer bucket schemas `-4 <= schema <= 8` using integer counts (`count_int`, `zero_count_int`, `positive_spans`/`positive_deltas`, `negative_spans`/`negative_deltas`) and total expanded dense bucket width `<= 16,384` per side (enforced during varint decoding before allocating bucket buffers).
  - Prometheus bucket index `i` covers `(base^(i-1), base^i]`, while OTel bucket index `k` covers `(base^k, base^(k+1)]`; accordingly `PositiveOffset` / `NegativeOffset` are converted as `prom_first_offset - 1`.
  - Sparse inter-span gaps are zero-filled into OTel's dense `PositiveBucketCounts` / `NegativeBucketCounts` arrays.
  - **Note on `zero_threshold`:** ClickHouse's standard `otel_metrics_exponential_histogram` table schema does not include a `ZeroThreshold` column, so Prometheus native histogram `zero_threshold` is not stored.
- **Incompatible schemas (explicit fallback):** Native histograms using custom explicit bucket boundaries (`schema == -53`), out-of-range exponential schemas (`schema < -4` or `schema > 8`), float-count native histograms (`count_float` / `zero_count_float` / `*_counts`), negative/invalid decoded bucket counts, or excessive span width (`> 16,384` buckets) cannot be losslessly represented in `otel_metrics_exponential_histogram`. Rather than failing the entire Remote Write batch, Bloodstream skips the incompatible histogram, preserves all other series in the request, and increments `bloodstream_incompatible_native_histograms_total`.

## OpenMetrics 1.0 Exposition Details

- `bloodstream-scraper` negotiates OpenMetrics 1.0 (`escaping=underscores`) and Prometheus 0.0.4 via the `Accept` header and selects the parser mode from the response `Content-Type` header (`application/openmetrics-text` vs `text/plain`).
- OpenMetrics floating-point second timestamps are parsed into integer nanoseconds (`i64`) preserving sub-second precision.
- `# UNIT <family> <unit>` populates `MetricUnit`.
- Inline OpenMetrics exemplars (`# {trace_id="..."} <val> [<ts>]`) are parsed and counted in `bloodstream_scrape_exemplars_seen_total` without rejecting the sample.
- OpenMetrics responses must terminate with `# EOF` with no trailing sample lines.

## Exported Observability Counters

- `bloodstream-prw` (`/metrics`): `bloodstream_incompatible_native_histograms_total`, `bloodstream_incomplete_families_total`
- `bloodstream-scraper` (`/metrics`): `bloodstream_scrape_counter_resets_total{job}`, `bloodstream_scrape_stale_markers_total{job}`, `bloodstream_scrape_incomplete_families_total{job}`, `bloodstream_scrape_exemplars_seen_total{job}`
