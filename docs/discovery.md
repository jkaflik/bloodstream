# Service Discovery, Relabeling & Target Churn

`bloodstream-scraper` supports Prometheus-compatible service discovery, target relabeling, metric relabeling, and dynamic target pool reconciliation with automatic staleness removal. Both YAML and TOML configuration formats support all discovery and relabeling options with full schema parity.

## Service Discovery Providers

### Static Discovery (`static_configs`)
Defines fixed host:port targets and static labels per job. Evaluated once at startup and merged cleanly with any dynamic discovery providers on the same job.

### File Service Discovery (`file_sd_configs`)
- Watches exact paths or directory glob patterns (`*`, `?`) matching JSON (`[{"targets": [...], "labels": {...}}]`) or YAML (`- targets: [...]\n  labels: {...}`) files.
- Attaches `__meta_filepath` to every discovered target group.
- Coerces unquoted YAML scalar labels (`bool`, integer, float, `null`) to strings.
- Retains last-known-good target groups per file across transient read, parse, or directory-listing errors; targets are removed only when a file is confirmed absent or updated cleanly.

### HTTP Service Discovery (`http_sd_configs`)
- Polls each configured HTTP(S) SD endpoint in its own independent background task so one slow endpoint cannot stall others.
- Supports Bearer token/file, Basic auth/file, pinned `tls_config.ca_file`, bounded response size, and `X-Prometheus-Refresh-Interval-Seconds` (clamped to `[5s, 1h]`).
- Attaches `__meta_url` (with query parameters and userinfo redacted) and retains the last-known-good target set on HTTP or JSON errors.

### Kubernetes List/Watch Discovery (`kubernetes_sd_configs`)
- Supports roles: `pod`, `service`, `endpoints`, `endpointslice`, and `node`.
- Automatically resolves in-cluster API server (`KUBERNETES_SERVICE_HOST` / `KUBERNETES_SERVICE_PORT`), projected ServiceAccount token (`/var/run/secrets/kubernetes.io/serviceaccount/token`), and CA bundle (`/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`), or explicit `api_server` / `bearer_token_file` / `tls_config.ca_file` overrides.
- Re-reads `bearer_token_file` before every list and watch request so projected ServiceAccount token rotation works without restarting.
- Paginates initial and resync lists via `limit=500` and `metadata.continue`, then streams incremental NDJSON watch events (`ADDED`, `MODIFIED`, `DELETED`, `BOOKMARK`), skipping unchanged object updates and triggering an automatic re-list with backoff on `410 Gone` or error events.
- **Role metadata notes:**
  - `pod`: emits one target per declared container port, plus one bare `podIP` target per portless container (`__meta_kubernetes_pod_container_name`).
  - `endpoints` and `endpointslice`: performs a best-effort Services list to attach `__meta_kubernetes_service_name`, `__meta_kubernetes_service_label_*`, and `__meta_kubernetes_service_annotation_*` (enabling standard `prometheus.io/scrape` annotation filtering). Cross-joining full Pod metadata onto `endpoints`/`endpointslice` is not performed; use `role: pod` when Pod labels/annotations are required. Missing `EndpointSlice` `conditions.ready` defaults to `"true"` per Kubernetes semantics.
  - `node`: falls back `InternalIP` → `ExternalIP` → `Hostname` and sets `instance` to the node name.

## Relabeling (`relabel_configs` & `metric_relabel_configs`)

All 11 standard Prometheus relabeling actions are supported: `replace`, `keep`, `drop`, `hashmod` (RFC 1321 MD5 tail big-endian `u64 % modulus`), `labelmap`, `labeldrop`, `labelkeep`, `lowercase`, `uppercase`, `keepequal`, and `dropequal`. Regular expressions are compiled once at startup using Blood's linear-time regex engine with Prometheus full-match anchoring `^(?s:(?:<regex>))$`.

### Target Relabeling (`relabel_configs`)
- Runs **before** scheduling and outside the pool lock.
- Exposes `__address__`, `__scheme__`, `__metrics_path__`, `__scrape_interval__`, `__scrape_timeout__`, `job`, and all discovery `__meta_*` labels.
- Supports `__param_<name>` labels, appending them URL-encoded to the target query string (redacted in `/targets` and error messages) before stripping all remaining `__*` labels.
- Dynamic target building is resilient: a single malformed target (bad URL, invalid scheme/duration, embedded credentials, or `server_name` mismatch) is skipped and logged without blocking adds or removals for valid sibling targets. Per-job discovered targets are bounded (`10,000` default); exceeding the limit retains the last-known-good target pool.

### Metric Relabeling (`metric_relabel_configs`)
- Runs **after** family reconstruction and **before** stateful counter-reset/staleness tracking and export, ensuring dropped series never pollute `TargetScrapeState` and `scrape_samples_post_metric_relabeling` reports the exact post-relabel row count.
- Synthetic scrape metrics (`up`, `scrape_duration_seconds`, `scrape_samples_scraped`, `scrape_samples_post_metric_relabeling`) bypass `metric_relabel_configs`, matching Prometheus.
- **Note on reconstructed families:** Because `metric_relabel_configs` runs on reconstructed typed rows (`otel_metrics_gauge`, `otel_metrics_sum`, `otel_metrics_histogram`, `otel_metrics_summary`), rules should match the family `__name__` and metric labels rather than classic `_bucket`/`_sum`/`_count`/`le`/`quantile` component labels.

## Target Churn & Stale Series Removal

`TargetPoolManager` reconciles target pools dynamically per `(job_idx, canonical_target_key)`:
- **Retained targets** keep their `TargetScrapeState` (counter start times and history) and scheduler phase intact across discovery updates.
- **Removed idle targets** immediately emit staleness markers (`FLAG_NO_RECORDED_VALUE` + `StaleNaN`) for all active scraped series plus the 4 synthetic scrape metrics (`up`, etc.), stamped strictly after the target's last scrape timestamp.
- **Removed in-flight targets** are marked `pending_removal` (and seamlessly reused if re-added before the scrape finishes). When the in-flight scrape completes, staleness markers are emitted immediately and the entry is cleaned up.
- **Backpressure resilience:** If the downstream ingest queue is full when a removal staleness batch is submitted, the batch is retained in a bounded retry queue (`64` batches) and retried by the scheduler loop until delivered.
