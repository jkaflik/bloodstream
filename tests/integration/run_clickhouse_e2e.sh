#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SCHEMA_SQL="${SCRIPT_DIR}/schema.sql"

CLICKHOUSE_IMAGE="${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:26.12-alpine}"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-testpass}"
CONTAINER_NAME="bloodstream-e2e-ch-$$-$(date +%s)"

TMPDIR_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/bloodstream-e2e.XXXXXX")"
CH_PORT=""
CH_URL=""
ACTIVE_PID=""
ACTIVE_LOG=""
CONTAINER_PAUSED=0
CONTAINER_STARTED=0

log() {
  printf '[e2e] %s\n' "$*"
}

die() {
  printf '[e2e] FAIL: %s\n' "$*" >&2
  if [[ -n "${ACTIVE_LOG}" && -f "${ACTIVE_LOG}" ]]; then
    printf '[e2e] --- last 60 lines of %s ---\n' "${ACTIVE_LOG}" >&2
    tail -n 60 "${ACTIVE_LOG}" >&2 || true
    printf '[e2e] --- end log ---\n' >&2
  fi
  exit 1
}

stop_active_pid_best_effort() {
  if [[ -n "${ACTIVE_PID}" ]]; then
    if kill -0 "${ACTIVE_PID}" 2>/dev/null; then
      kill -TERM "${ACTIVE_PID}" 2>/dev/null || true
      for _ in $(seq 1 50); do
        if ! kill -0 "${ACTIVE_PID}" 2>/dev/null; then
          break
        fi
        sleep 0.1
      done
      if kill -0 "${ACTIVE_PID}" 2>/dev/null; then
        kill -KILL "${ACTIVE_PID}" 2>/dev/null || true
      fi
    fi
    wait "${ACTIVE_PID}" 2>/dev/null || true
    ACTIVE_PID=""
  fi
}

cleanup() {
  local rc=$?
  set +e
  stop_active_pid_best_effort
  if [[ "${CONTAINER_PAUSED}" -eq 1 ]]; then
    docker unpause "${CONTAINER_NAME}" >/dev/null 2>&1 || true
    CONTAINER_PAUSED=0
  fi
  if [[ "${CONTAINER_STARTED}" -eq 1 ]]; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
    CONTAINER_STARTED=0
  fi
  rm -rf "${TMPDIR_ROOT}"
  exit "${rc}"
}
trap cleanup EXIT

find_free_port() {
  python3 - <<'PY'
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

wait_for_http_ok() {
  local url="$1"
  local label="$2"
  local timeout_sec="${3:-30}"
  local deadline=$((SECONDS + timeout_sec))
  while (( SECONDS < deadline )); do
    if curl -fsS --max-time 2 "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.2
  done
  die "Timed out waiting for ${label} at ${url}"
}

ch_query() {
  local sql="$1"
  local out
  if ! out="$(curl -sS -w '\n%{http_code}' \
    --max-time 15 \
    -H "X-ClickHouse-User: ${CLICKHOUSE_USER}" \
    -H "X-ClickHouse-Key: ${CLICKHOUSE_PASSWORD}" \
    --data-binary "${sql}" \
    "${CH_URL}/")"; then
    die "ClickHouse HTTP request failed for query: ${sql}"
  fi
  local code="${out##*$'\n'}"
  local body="${out%$'\n'*}"
  if [[ "${code}" != "200" ]]; then
    die "ClickHouse returned HTTP ${code} for query [${sql}]: ${body}"
  fi
  printf '%s' "${body}"
}

ch_exec_file() {
  local path="$1"
  python3 - "${CH_URL}" "${CLICKHOUSE_USER}" "${CLICKHOUSE_PASSWORD}" "${path}" <<'PY'
import sys, urllib.request, urllib.error

url, user, pwd, sql_path = sys.argv[1:5]
with open(sql_path, "r", encoding="utf-8") as f:
    raw = f.read()

lines = [ln for ln in raw.splitlines() if not ln.lstrip().startswith("--")]
stmts = [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
for stmt in stmts:
    req = urllib.request.Request(
        url + "/",
        data=stmt.encode("utf-8"),
        method="POST",
        headers={
            "X-ClickHouse-User": user,
            "X-ClickHouse-Key": pwd,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            if resp.status != 200:
                raise RuntimeError(f"unexpected HTTP {resp.status}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        raise RuntimeError(f"DDL failed HTTP {e.code}: {body}\nSQL:\n{stmt}") from e
PY
}

stop_process_expect_zero() {
  local label="$1"
  local pid="${ACTIVE_PID}"
  [[ -n "${pid}" ]] || die "No active process to stop for ${label}"
  kill -TERM "${pid}"
  local rc=0
  wait "${pid}" || rc=$?
  ACTIVE_PID=""
  if [[ "${rc}" -ne 0 ]]; then
    die "${label} exited with status ${rc} after SIGTERM (expected 0)"
  fi
}

parse_prom_metrics_py() {
  local url="$1"
  python3 - "${url}" <<'PY'
import re, sys, urllib.request

url = sys.argv[1]
with urllib.request.urlopen(url, timeout=5) as resp:
    text = resp.read().decode("utf-8", "replace")

print(text, end="")
PY
}

wait_for_metrics_drain() {
  local metrics_url="$1"
  local timeout_sec="${2:-45}"
  local mode="${3:-exact}"
  local route="${4:-}"
  local source="${5:-otlp}"
  python3 - "${metrics_url}" "${timeout_sec}" "${mode}" "${route}" "${source}" <<'PY'
import re, sys, time, urllib.request

url, timeout_s, mode, route, source = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
line_re = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$')
lbl_re = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

def scrape():
    with urllib.request.urlopen(url, timeout=5) as resp:
        text = resp.read().decode("utf-8", "replace")
    samples = []
    for raw in text.splitlines():
        raw = raw.strip()
        if not raw or raw.startswith("#"):
            continue
        m = line_re.match(raw)
        if not m:
            continue
        name, lbl_s, val_s = m.group(1), m.group(2) or "", m.group(3)
        labels = {k: v for k, v in lbl_re.findall(lbl_s)}
        samples.append((name, labels, float(val_s)))
    return samples

def get_gauge(samples, name):
    for n, _, v in samples:
        if n == name:
            return int(round(v))
    return 0

def sum_counter(samples, name, label_filter=None):
    total = 0
    for n, lbls, v in samples:
        if n != name:
            continue
        if label_filter and any(lbls.get(k) != val for k, val in label_filter.items()):
            continue
        total += int(round(v))
    return total

deadline = time.monotonic() + timeout_s
last = None
while time.monotonic() < deadline:
    try:
        s = scrape()
        segs = get_gauge(s, "bloodstream_metrics_spool_segments")
        inflight = get_gauge(s, "bloodstream_metrics_in_flight_flushes")
        received = sum_counter(s, "bloodstream_metrics_received_points_total", {"source": source})
        if route:
            written = sum_counter(s, "bloodstream_metrics_written_points_total", {"route": route})
            failed = sum_counter(s, "bloodstream_metrics_send_failed_total", {"route": route})
        else:
            written = sum_counter(s, "bloodstream_metrics_written_points_total")
            failed = sum_counter(s, "bloodstream_metrics_send_failed_total")
        last = (segs, inflight, received, written, failed)
        if segs == 0 and inflight == 0:
            if mode == "exact" and received > 0 and (written + failed) >= received:
                sys.exit(0)
            if mode == "drained_positive" and written > 0:
                sys.exit(0)
            if mode == "drained_only":
                sys.exit(0)
    except Exception as exc:
        last = str(exc)
    time.sleep(0.25)

raise SystemExit(f"Timed out waiting for metrics drain ({mode}, route={route!r}, source={source!r}); last={last!r}")
PY
}

build_or_check_binaries() {
  mkdir -p "${TMPDIR_ROOT}/bin"

  if [[ -z "${BLOODSTREAM_METRICS_BIN:-}" ]]; then
    BLOODSTREAM_METRICS_BIN="${TMPDIR_ROOT}/bin/bloodstream-metrics"
    log "Building bloodstream-metrics (--release --lto thin)..."
    (cd "${REPO_ROOT}" && blood build bloodstream_metrics.main --release --lto thin -o "${BLOODSTREAM_METRICS_BIN}")
  fi
  if [[ -z "${BLOODSTREAM_PRW_BIN:-}" ]]; then
    BLOODSTREAM_PRW_BIN="${TMPDIR_ROOT}/bin/bloodstream-prw"
    log "Building bloodstream-prw (--release --lto thin)..."
    (cd "${REPO_ROOT}" && blood build bloodstream.main --release --lto thin -o "${BLOODSTREAM_PRW_BIN}")
  fi
  if [[ -z "${BLOODSTREAM_SCRAPER_BIN:-}" ]]; then
    BLOODSTREAM_SCRAPER_BIN="${TMPDIR_ROOT}/bin/bloodstream-scraper"
    log "Building bloodstream-scraper (--release --lto thin)..."
    (cd "${REPO_ROOT}" && blood build bloodstream_scraper.main --release --lto thin -o "${BLOODSTREAM_SCRAPER_BIN}")
  fi
  if [[ -z "${BS_CHAOS_BIN:-}" ]]; then
    BS_CHAOS_BIN="${TMPDIR_ROOT}/bin/bs_chaos"
    log "Building bs_chaos (--release --lto thin)..."
    (cd "${REPO_ROOT}" && blood build bs_chaos.main --release --lto thin -o "${BS_CHAOS_BIN}")
  fi

  [[ -x "${BLOODSTREAM_METRICS_BIN}" ]] || die "BLOODSTREAM_METRICS_BIN not executable: ${BLOODSTREAM_METRICS_BIN}"
  [[ -x "${BLOODSTREAM_PRW_BIN}" ]] || die "BLOODSTREAM_PRW_BIN not executable: ${BLOODSTREAM_PRW_BIN}"
  [[ -x "${BLOODSTREAM_SCRAPER_BIN}" ]] || die "BLOODSTREAM_SCRAPER_BIN not executable: ${BLOODSTREAM_SCRAPER_BIN}"
  [[ -x "${BS_CHAOS_BIN}" ]] || die "BS_CHAOS_BIN not executable: ${BS_CHAOS_BIN}"
  log "Binaries ready:"
  log "  bloodstream-metrics: ${BLOODSTREAM_METRICS_BIN}"
  log "  bloodstream-prw:     ${BLOODSTREAM_PRW_BIN}"
  log "  bloodstream-scraper: ${BLOODSTREAM_SCRAPER_BIN}"
  log "  bs_chaos:            ${BS_CHAOS_BIN}"
}

start_clickhouse() {
  CH_PORT="$(find_free_port)"
  CH_URL="http://127.0.0.1:${CH_PORT}"

  log "Starting ClickHouse container ${CONTAINER_NAME} (${CLICKHOUSE_IMAGE}) on ${CH_URL}..."
  if ! docker image inspect "${CLICKHOUSE_IMAGE}" >/dev/null 2>&1; then
    docker pull "${CLICKHOUSE_IMAGE}"
  fi
  docker run -d --name "${CONTAINER_NAME}" \
    -p "127.0.0.1:${CH_PORT}:8123" \
    -e "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1" \
    -e "CLICKHOUSE_USER=${CLICKHOUSE_USER}" \
    -e "CLICKHOUSE_PASSWORD=${CLICKHOUSE_PASSWORD}" \
    "${CLICKHOUSE_IMAGE}" >/dev/null
  CONTAINER_STARTED=1

  wait_for_http_ok "${CH_URL}/ping" "ClickHouse HTTP /ping" 60
  local ch_ver
  ch_ver="$(ch_query "SELECT version()")"
  log "ClickHouse ready: version=${ch_ver}"

  ch_exec_file "${SCHEMA_SQL}"
  log "Applied ${SCHEMA_SQL}"
}

truncate_otel_tables() {
  ch_query "TRUNCATE TABLE default.otel_metrics_gauge" >/dev/null
  ch_query "TRUNCATE TABLE default.otel_metrics_sum" >/dev/null
  ch_query "TRUNCATE TABLE default.otel_metrics_histogram" >/dev/null
  ch_query "TRUNCATE TABLE default.otel_metrics_exponential_histogram" >/dev/null
  ch_query "TRUNCATE TABLE default.otel_metrics_summary" >/dev/null
}

start_metrics_agent() {
  local cfg_path="$1"
  local log_path="$2"
  local port="$3"
  ACTIVE_LOG="${log_path}"
  BLOODSTREAM_CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD}" \
    "${BLOODSTREAM_METRICS_BIN}" --config "${cfg_path}" >"${log_path}" 2>&1 &
  ACTIVE_PID=$!
  wait_for_http_ok "http://127.0.0.1:${port}/readyz" "bloodstream-metrics /readyz" 20
}

find_distinct_port() {
  local other="$1"
  local candidate
  while true; do
    candidate="$(find_free_port)"
    if [[ "${candidate}" != "${other}" ]]; then
      printf '%s' "${candidate}"
      return 0
    fi
  done
}

verify_otel_5tables() {
  local label="$1"
  local source="$2"
  local metrics_text="$3"
  local check_rich_cols="${4:-1}"
  python3 - "${CH_URL}" "${CLICKHOUSE_USER}" "${CLICKHOUSE_PASSWORD}" "${label}" "${source}" "${metrics_text}" "${check_rich_cols}" <<'PY'
import re, sys, urllib.request, urllib.error

ch_url, ch_user, ch_pwd, label, source, metrics_text, check_rich_s = sys.argv[1:8]
check_rich = check_rich_s == "1"
line_re = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$')
lbl_re = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

def parse_metrics(text):
    out = []
    for raw in text.splitlines():
        raw = raw.strip()
        if not raw or raw.startswith("#"):
            continue
        m = line_re.match(raw)
        if not m:
            continue
        labels = {k: v for k, v in lbl_re.findall(m.group(2) or "")}
        out.append((m.group(1), labels, int(round(float(m.group(3))))))
    return out

def get_metric(samples, name, label_filter):
    total = 0
    for n, lbls, v in samples:
        if n == name and all(lbls.get(k) == val for k, val in label_filter.items()):
            total += v
    return total

def query_scalar(sql):
    req = urllib.request.Request(
        ch_url + "/",
        data=sql.encode("utf-8"),
        method="POST",
        headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pwd},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.read().decode("utf-8").strip()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"CH HTTP {e.code}: {e.read().decode('utf-8','replace')}\nSQL: {sql}") from e

samples = parse_metrics(metrics_text)
received = get_metric(samples, "bloodstream_metrics_received_points_total", {"source": source})
send_failed = get_metric(samples, "bloodstream_metrics_send_failed_total", {})
assert received > 0, f"[{label}] expected received ({source}) > 0"
assert send_failed == 0, f"[{label}] expected send_failed == 0, got {send_failed}"

route_table_map = [
    ("otel_gauge", "default.otel_metrics_gauge"),
    ("otel_sum", "default.otel_metrics_sum"),
    ("otel_histogram", "default.otel_metrics_histogram"),
    ("otel_exp_histogram", "default.otel_metrics_exponential_histogram"),
    ("otel_summary", "default.otel_metrics_summary"),
]

sum_ch = 0
sum_written = 0
for route, table in route_table_map:
    written = get_metric(samples, "bloodstream_metrics_written_points_total", {"route": route})
    ch_count = int(query_scalar(f"SELECT count() FROM {table}"))
    assert ch_count == written, f"[{label}] {table}: ClickHouse count {ch_count} != written {written}"
    assert ch_count > 0, f"[{label}] {table}: expected > 0 rows"
    sum_ch += ch_count
    sum_written += written

assert sum_written == received, f"[{label}] sum(written)={sum_written} != received={received}"
assert sum_ch == received, f"[{label}] sum(ch)={sum_ch} != received={received}"

if check_rich:
    checks = [
        ("gauge ResourceAttributes non-empty", "SELECT countIf(length(ResourceAttributes) > 0) FROM default.otel_metrics_gauge", "gt0"),
        ("gauge Attributes non-empty", "SELECT countIf(length(Attributes) > 0) FROM default.otel_metrics_gauge", "gt0"),
        ("sum AggregationTemporality in (1,2)", "SELECT countIf(AggregationTemporality NOT IN (1, 2)) FROM default.otel_metrics_sum", "eq0"),
        ("sum IsMonotonic = 1", "SELECT countIf(IsMonotonic = 1) FROM default.otel_metrics_sum", "gt0"),
        ("sum IsMonotonic = 0", "SELECT countIf(IsMonotonic = 0) FROM default.otel_metrics_sum", "gt0"),
        ("histogram BucketCounts non-empty", "SELECT countIf(length(BucketCounts) > 0) FROM default.otel_metrics_histogram", "gt0"),
        ("histogram ExplicitBounds non-empty", "SELECT countIf(length(ExplicitBounds) > 0) FROM default.otel_metrics_histogram", "gt0"),
        ("histogram AggregationTemporality in (1,2)", "SELECT countIf(AggregationTemporality NOT IN (1, 2)) FROM default.otel_metrics_histogram", "eq0"),
        ("exp_histogram PositiveBucketCounts non-empty", "SELECT countIf(length(PositiveBucketCounts) > 0) FROM default.otel_metrics_exponential_histogram", "gt0"),
        ("exp_histogram Scale < 0", "SELECT countIf(Scale < 0) FROM default.otel_metrics_exponential_histogram", "gt0"),
        ("exp_histogram Scale >= 0", "SELECT countIf(Scale >= 0) FROM default.otel_metrics_exponential_histogram", "gt0"),
        ("exp_histogram AggregationTemporality in (1,2)", "SELECT countIf(AggregationTemporality NOT IN (1, 2)) FROM default.otel_metrics_exponential_histogram", "eq0"),
        ("exp_histogram ZeroThreshold >= 0", "SELECT countIf(ZeroThreshold < 0) FROM default.otel_metrics_exponential_histogram", "eq0"),
        ("summary ValueAtQuantiles.Quantile non-empty", "SELECT countIf(length(ValueAtQuantiles.Quantile) > 0) FROM default.otel_metrics_summary", "gt0"),
        ("summary ValueAtQuantiles.Value non-empty", "SELECT countIf(length(ValueAtQuantiles.Value) > 0) FROM default.otel_metrics_summary", "gt0"),
    ]
    for chk_label, sql, op in checks:
        val = int(query_scalar(sql))
        if op == "eq0":
            assert val == 0, f"[{label}] check failed ({chk_label}): {val} invalid rows"
        else:
            assert val > 0, f"[{label}] check failed ({chk_label}): got {val}"

print(f"[e2e] {label} OK: received={received} rows (source={source}, gauge/sum/hist/exp_hist/summary verified)")
PY
}

# ---------------------------------------------------------------------------
# Scenario 1: Default 5-table typed OTel routing across zstd, lz4, none.
# ---------------------------------------------------------------------------
run_scenario_1() {
  log "=== Scenario 1: Default 5-table typed OTel routing (zstd, lz4, none) ==="
  local comp
  for comp in zstd lz4 none; do
    log "Scenario 1 [${comp}]: starting..."
    truncate_otel_tables

    local port
    port="$(find_free_port)"
    local state_dir="${TMPDIR_ROOT}/s1_${comp}_state"
    local cfg_path="${TMPDIR_ROOT}/s1_${comp}.toml"
    local log_path="${TMPDIR_ROOT}/s1_${comp}.log"
    mkdir -p "${state_dir}"

    cat >"${cfg_path}" <<EOF
[server]
addr = "127.0.0.1"
port = ${port}
grpc_enabled = false
max_body_bytes = 16777216
drain_ms = 5000

[spool]
state_dir = "${state_dir}"
max_bytes = 67108864

[clickhouse]
url = "${CH_URL}"
database = "default"
username = "${CLICKHOUSE_USER}"
compression = "${comp}"
async_insert = true
wait_for_async_insert = true
timeout_ms = 15000
allow_private_ips = true
workers = 2
otel_gauge_table = "otel_metrics_gauge"
otel_sum_table = "otel_metrics_sum"
otel_histogram_table = "otel_metrics_histogram"
otel_exp_histogram_table = "otel_metrics_exponential_histogram"
otel_summary_table = "otel_metrics_summary"
EOF

    start_metrics_agent "${cfg_path}" "${log_path}" "${port}"

    local chaos_out
    if ! chaos_out="$("${BS_CHAOS_BIN}" \
      --mode otlp-metrics \
      --url "http://127.0.0.1:${port}/v1/metrics" \
      --workers 6 \
      --requests 180 \
      --fault-pct 30 \
      --series 8 \
      --samples 4 \
      --seed 42 \
      --timeout-ms 10000)"; then
      die "Scenario 1 [${comp}]: bs_chaos failed: ${chaos_out}"
    fi
    log "Scenario 1 [${comp}]: bs_chaos completed"

    wait_for_metrics_drain "http://127.0.0.1:${port}/metrics" 60 "exact" "" "otlp"
    local metrics_text
    metrics_text="$(parse_prom_metrics_py "http://127.0.0.1:${port}/metrics")"

    stop_process_expect_zero "bloodstream-metrics (s1/${comp})"

    verify_otel_5tables "Scenario 1 [${comp}]" "otlp" "${metrics_text}" 1
  done
}

# ---------------------------------------------------------------------------
# Scenario 2: Custom [[pipeline]] (filter + regex/case transforms + stateful
#             DeltaConverter + schema-driven projection + restart persistence).
# ---------------------------------------------------------------------------
run_scenario_2() {
  log "=== Scenario 2: Custom [[pipeline]] + transforms + delta + UUID + restart ==="
  ch_query "TRUNCATE TABLE default.structured_usage_metrics" >/dev/null

  local port
  port="$(find_free_port)"
  local state_dir="${TMPDIR_ROOT}/s2_state"
  local cfg_path="${TMPDIR_ROOT}/s2.toml"
  local log_path="${TMPDIR_ROOT}/s2.log"
  mkdir -p "${state_dir}"

  cat >"${cfg_path}" <<EOF
[server]
addr = "127.0.0.1"
port = ${port}
grpc_enabled = false
max_body_bytes = 16777216
drain_ms = 5000

[spool]
state_dir = "${state_dir}"
max_bytes = 67108864

[clickhouse]
url = "${CH_URL}"
database = "default"
username = "${CLICKHOUSE_USER}"
compression = "zstd"
async_insert = true
wait_for_async_insert = true
timeout_ms = 15000
allow_private_ips = true
workers = 2

[[pipeline]]
name = "usage_pipe"

[pipeline.filter]
include_metrics = ["app.*"]
include_kinds = ["sum"]

[[pipeline.attr_rule]]
op = "replace_regex"
scope = "datapoint"
key = "route"
pattern = "/[0-9]+"
replacement = "/:id"

[[pipeline.attr_rule]]
op = "lowercase"
scope = "resource"
key = "env"

[[pipeline.attr_rule]]
op = "set"
scope = "datapoint"
key = "pipeline_tag"
value = "e2e"

[pipeline.delta]
enabled = true
metrics = ["app.usage.bytes", "app.active.connections", "app.requests.total", "app.bytes.sent"]
initial_value = "drop"
max_series = 100000
stale_ttl_ns = 3600000000000

[pipeline.projection]
table = "structured_usage_metrics"
on_error = "drop_row"
match_metrics = ["app.*"]
match_kinds = ["sum"]

[[pipeline.projection.column]]
name = "event_time"
type = "DateTime"
expr = "timestamp_sec()"

[[pipeline.projection.column]]
name = "entity_id"
type = "UUID"
expr = "uuid(coalesce(attr.entity_id, resource.entity_id))"

[[pipeline.projection.column]]
name = "service_name"
type = "LowCardinality(String)"
expr = "service_name()"

[[pipeline.projection.column]]
name = "metric"
type = "LowCardinality(String)"
expr = "metric_name()"

[[pipeline.projection.column]]
name = "metric_type"
type = "LowCardinality(String)"
expr = "metric_kind_short()"

[[pipeline.projection.column]]
name = "value"
type = "Float64"
expr = "value()"

[[pipeline.projection.column]]
name = "exact_value"
type = "Int64"
expr = "value_int()"

[[pipeline.projection.column]]
name = "label_names"
type = "Array(LowCardinality(String))"
expr = "label_keys()"

[[pipeline.projection.column]]
name = "label_values"
type = "Array(LowCardinality(String))"
expr = "label_values()"

[[pipeline.projection.column]]
name = "labels"
type = "Map(LowCardinality(String), String)"
expr = "labels_map()"
EOF

  start_metrics_agent "${cfg_path}" "${log_path}" "${port}"

  # Send deterministic OTLP protobuf batches across identity, gzip, and zstd.
  python3 - "http://127.0.0.1:${port}/v1/metrics" "phase1" <<'PY'
import gzip, struct, subprocess, sys, urllib.request, urllib.error

def compress_zstd(data: bytes) -> bytes:
    try:
        from compression import zstd as _zstd
        return _zstd.compress(data)
    except ImportError:
        proc = subprocess.run(["zstd", "-q", "-c"], input=data, capture_output=True, check=True)
        return proc.stdout

def varint(n: int) -> bytes:
    if n < 0:
        n &= (1 << 64) - 1
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)

def tag(field_no: int, wire_type: int) -> bytes:
    return varint((field_no << 3) | wire_type)

def f_str(field_no: int, s: str) -> bytes:
    b = s.encode("utf-8")
    return tag(field_no, 2) + varint(len(b)) + b

def f_msg(field_no: int, payload: bytes) -> bytes:
    return tag(field_no, 2) + varint(len(payload)) + payload

def f_fixed64(field_no: int, v: int) -> bytes:
    return tag(field_no, 1) + struct.pack("<Q", v)

def f_sfixed64(field_no: int, v: int) -> bytes:
    return tag(field_no, 1) + struct.pack("<q", v)

def f_varint(field_no: int, v: int) -> bytes:
    return tag(field_no, 0) + varint(v)

def kv_str(field_no: int, k: str, v: str) -> bytes:
    av = f_str(1, v)
    return f_msg(field_no, f_str(1, k) + f_msg(2, av))

def number_dp(start_ns: int, time_ns: int, int_val: int, attrs: dict) -> bytes:
    b = f_fixed64(2, start_ns) + f_fixed64(3, time_ns) + f_sfixed64(6, int_val)
    for k, v in attrs.items():
        b += kv_str(7, k, v)
    return b

def sum_metric(name: str, is_monotonic: bool, dps: list[bytes]) -> bytes:
    sw = b"".join(f_msg(1, dp) for dp in dps)
    sw += f_varint(2, 2)  # CUMULATIVE
    sw += f_varint(3, 1 if is_monotonic else 0)
    return f_str(1, name) + f_str(2, "deterministic test") + f_str(3, "1") + f_msg(7, sw)

def wrap_otlp(res_attrs: dict, metrics: list[bytes]) -> bytes:
    res = b"".join(kv_str(1, k, v) for k, v in res_attrs.items())
    scope = f_str(1, "e2e.meter") + f_str(2, "1.0.0")
    sm = f_msg(1, scope) + b"".join(f_msg(2, m) for m in metrics)
    rm = f_msg(1, res) + f_msg(2, sm)
    return f_msg(1, rm)

def post(url: str, body: bytes, encoding: str = ""):
    headers = {"Content-Type": "application/x-protobuf"}
    if encoding:
        headers["Content-Encoding"] = encoding
        if encoding == "gzip":
            body = gzip.compress(body)
        elif encoding == "zstd":
            body = compress_zstd(body)
        else:
            raise ValueError(encoding)
    req = urllib.request.Request(url, data=body, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            assert resp.status == 200, f"expected 200, got {resp.status}"
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"POST failed HTTP {e.code}: {e.read().decode('utf-8','replace')}") from e

url = sys.argv[1]
base_ns = 1_700_000_000_000_000_000
good_uuid = "11223344-5566-7788-99aa-bbccddeeff00"
bad_uuid_entity = "not-a-uuid"

res_attrs = {"service.name": "det-svc", "env": "PROD"}
mono_attrs = {"entity_id": good_uuid, "route": "/users/12345"}
nonmono_attrs = {"entity_id": good_uuid, "route": "/orders/999"}
bad_attrs = {"entity_id": bad_uuid_entity, "route": "/bad/1"}

# 1) Identity: initial observations (dropped by initial_value = "drop") + exact large Int64 increment (+15)
m1 = sum_metric("app.usage.bytes", True, [
    number_dp(base_ns, base_ns + 1_000_000_000, 9007199254740993, mono_attrs),
    number_dp(base_ns, base_ns + 2_000_000_000, 9007199254741008, mono_attrs),
])
post(url, wrap_otlp(res_attrs, [m1]), "")

# 2) Gzip: counter reset (newer start_time, value=42 -> delta=42) + malformed UUID (dropped atomically)
m2_reset = sum_metric("app.usage.bytes", True, [
    number_dp(base_ns + 2_500_000_000, base_ns + 3_000_000_000, 42, mono_attrs),
])
m2_bad = sum_metric("app.usage.bytes", True, [
    number_dp(base_ns, base_ns + 1_000_000_000, 10, bad_attrs),
    number_dp(base_ns, base_ns + 2_000_000_000, 20, bad_attrs),
])
post(url, wrap_otlp(res_attrs, [m2_reset, m2_bad]), "gzip")

# 3) Zstd: non-monotonic cumulative sum (100 -> 73 -> signed delta -27)
m3 = sum_metric("app.active.connections", False, [
    number_dp(base_ns, base_ns + 1_000_000_000, 100, nonmono_attrs),
    number_dp(base_ns, base_ns + 2_000_000_000, 73, nonmono_attrs),
])
post(url, wrap_otlp(res_attrs, [m3]), "zstd")
print("[e2e] Scenario 2 phase 1 deterministic OTLP requests sent (identity, gzip, zstd)")
PY

  # Also send a bs_chaos burst through the custom pipeline.
  local chaos_out
  if ! chaos_out="$("${BS_CHAOS_BIN}" \
    --mode otlp-metrics \
    --url "http://127.0.0.1:${port}/v1/metrics" \
    --workers 4 \
    --requests 100 \
    --fault-pct 30 \
    --series 8 \
    --samples 4 \
    --seed 99 \
    --timeout-ms 10000)"; then
    die "Scenario 2: bs_chaos failed: ${chaos_out}"
  fi
  log "Scenario 2: bs_chaos burst completed"

  wait_for_metrics_drain "http://127.0.0.1:${port}/metrics" 60 "drained_positive" "usage_pipe"

  # Verify delta checkpoint persisted on disk with BSD1 header.
  local delta_file="${state_dir}/delta_usage_pipe.state"
  [[ -f "${delta_file}" ]] || die "Scenario 2: missing delta state file ${delta_file}"
  local first_line
  first_line="$(head -n 1 "${delta_file}")"
  [[ "${first_line}" == "BSD1" ]] || die "Scenario 2: expected BSD1 header in ${delta_file}, got '${first_line}'"
  log "Scenario 2: verified ${delta_file} header=BSD1"

  # Verify all deterministic rows before restart.
  python3 - "${CH_URL}" "${CLICKHOUSE_USER}" "${CLICKHOUSE_PASSWORD}" <<'PY'
import json, sys, urllib.request, urllib.error

ch_url, ch_user, ch_pwd = sys.argv[1:4]
def query_json(sql):
    req = urllib.request.Request(
        ch_url + "/",
        data=(sql + " FORMAT JSONEachRow").encode("utf-8"),
        method="POST",
        headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pwd},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8").strip()
            if not raw:
                return []
            return [json.loads(ln) for ln in raw.splitlines()]
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"CH HTTP {e.code}: {e.read().decode('utf-8','replace')}\nSQL: {sql}") from e

def query_scalar(sql):
    req = urllib.request.Request(
        ch_url + "/",
        data=sql.encode("utf-8"),
        method="POST",
        headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pwd},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.read().decode("utf-8").strip()

# Exact UUID round-trip + deterministic rows.
rows = query_json("""
SELECT
    toString(entity_id) AS entity_id,
    service_name,
    metric,
    metric_type,
    exact_value,
    value,
    labels['env'] AS env,
    labels['route'] AS route,
    labels['pipeline_tag'] AS pipeline_tag,
    length(label_names) AS n_names,
    length(label_values) AS n_vals
FROM default.structured_usage_metrics
WHERE service_name = 'det-svc'
ORDER BY metric, event_time
""")

assert len(rows) == 3, f"expected exactly 3 deterministic rows before restart (bad UUID dropped!), got {len(rows)}: {rows}"

usage_rows = [r for r in rows if r["metric"] == "app.usage.bytes"]
conn_rows = [r for r in rows if r["metric"] == "app.active.connections"]
assert len(usage_rows) == 2, f"expected 2 app.usage.bytes rows, got {usage_rows}"
assert len(conn_rows) == 1, f"expected 1 app.active.connections row, got {conn_rows}"

for r in rows:
    assert r["entity_id"] == "11223344-5566-7788-99aa-bbccddeeff00", f"UUID wire order mismatch: {r['entity_id']!r}"
    assert r["env"] == "prod", f"expected lowercase env='prod', got {r['env']!r}"
    assert r["pipeline_tag"] == "e2e", f"expected pipeline_tag='e2e', got {r['pipeline_tag']!r}"
    assert r["n_names"] == r["n_vals"], f"label_names/values length mismatch: {r}"

assert [int(r["exact_value"]) for r in usage_rows] == [15, 42], f"expected [15, 42] exact_value deltas, got {usage_rows}"
assert all(r["route"] == "/users/:id" for r in usage_rows), f"expected regex-replaced /users/:id, got {usage_rows}"
assert all(r["metric_type"] == "counter" for r in usage_rows), f"expected metric_type='counter', got {usage_rows}"

assert int(conn_rows[0]["exact_value"]) == -27, f"expected signed delta -27, got {conn_rows[0]}"
assert conn_rows[0]["route"] == "/orders/:id", f"expected regex-replaced /orders/:id, got {conn_rows[0]}"
assert conn_rows[0]["metric_type"] == "gauge", f"expected non-monotonic sum metric_type='gauge', got {conn_rows[0]}"

bad_len = int(query_scalar("SELECT countIf(length(label_names) != length(label_values)) FROM default.structured_usage_metrics"))
assert bad_len == 0, f"expected 0 mismatched label array lengths, got {bad_len}"

total = int(query_scalar("SELECT count() FROM default.structured_usage_metrics"))
assert total > 3, f"expected chaos burst to insert additional rows (>3), got {total}"
print(f"[e2e] Scenario 2 phase 1 OK: total_rows={total}, det_deltas=[15, 42, -27], uuid round-trip exact")
PY

  # Restart bloodstream-metrics on the SAME state_dir and send increment 42 -> 67 (delta=25).
  stop_process_expect_zero "bloodstream-metrics (s2 phase 1)"
  port="$(find_free_port)"
  sed -i.bak "s/^port = .*/port = ${port}/" "${cfg_path}"
  rm -f "${cfg_path}.bak"
  start_metrics_agent "${cfg_path}" "${TMPDIR_ROOT}/s2_restart.log" "${port}"

  python3 - "http://127.0.0.1:${port}/v1/metrics" <<'PY'
import struct, sys, urllib.request

def varint(n: int) -> bytes:
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)

def tag(field_no: int, wire_type: int) -> bytes:
    return varint((field_no << 3) | wire_type)

def f_str(field_no: int, s: str) -> bytes:
    b = s.encode("utf-8")
    return tag(field_no, 2) + varint(len(b)) + b

def f_msg(field_no: int, payload: bytes) -> bytes:
    return tag(field_no, 2) + varint(len(payload)) + payload

def f_fixed64(field_no: int, v: int) -> bytes:
    return tag(field_no, 1) + struct.pack("<Q", v)

def f_sfixed64(field_no: int, v: int) -> bytes:
    return tag(field_no, 1) + struct.pack("<q", v)

def f_varint(field_no: int, v: int) -> bytes:
    return tag(field_no, 0) + varint(v)

def kv_str(field_no: int, k: str, v: str) -> bytes:
    return f_msg(field_no, f_str(1, k) + f_msg(2, f_str(1, v)))

base_ns = 1_700_000_000_000_000_000
dp = (
    f_fixed64(2, base_ns + 2_500_000_000)
    + f_fixed64(3, base_ns + 4_000_000_000)
    + f_sfixed64(6, 67)
    + kv_str(7, "entity_id", "11223344-5566-7788-99aa-bbccddeeff00")
    + kv_str(7, "route", "/users/12345")
)
sw = f_msg(1, dp) + f_varint(2, 2) + f_varint(3, 1)
metric = f_str(1, "app.usage.bytes") + f_str(2, "deterministic test") + f_str(3, "1") + f_msg(7, sw)
res = kv_str(1, "service.name", "det-svc") + kv_str(1, "env", "PROD")
sm = f_msg(1, f_str(1, "e2e.meter") + f_str(2, "1.0.0")) + f_msg(2, metric)
req_bytes = f_msg(1, f_msg(1, res) + f_msg(2, sm))

req = urllib.request.Request(
    sys.argv[1],
    data=req_bytes,
    method="POST",
    headers={"Content-Type": "application/x-protobuf"},
)
with urllib.request.urlopen(req, timeout=15) as resp:
    assert resp.status == 200, f"expected 200, got {resp.status}"
PY

  wait_for_metrics_drain "http://127.0.0.1:${port}/metrics" 30 "drained_positive" "usage_pipe"
  stop_process_expect_zero "bloodstream-metrics (s2 phase 2)"

  python3 - "${CH_URL}" "${CLICKHOUSE_USER}" "${CLICKHOUSE_PASSWORD}" <<'PY'
import sys, urllib.request
ch_url, ch_user, ch_pwd = sys.argv[1:4]
sql = """
SELECT exact_value
FROM default.structured_usage_metrics
WHERE service_name = 'det-svc' AND metric = 'app.usage.bytes'
ORDER BY event_time
"""
req = urllib.request.Request(
    ch_url + "/",
    data=sql.encode("utf-8"),
    method="POST",
    headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pwd},
)
with urllib.request.urlopen(req, timeout=15) as resp:
    vals = [int(x) for x in resp.read().decode("utf-8").strip().splitlines() if x]
assert vals == [15, 42, 25], f"expected [15, 42, 25] after restart (delta state persistence!), got {vals}"
print("[e2e] Scenario 2 OK: restart delta persistence verified [15, 42, 25]")
PY
}

# ---------------------------------------------------------------------------
# Scenario 3: Real ClickHouse outage (docker pause) + SIGKILL crash recovery.
# ---------------------------------------------------------------------------
run_scenario_3() {
  log "=== Scenario 3: ClickHouse outage (docker pause) + SIGKILL recovery ==="
  ch_query "TRUNCATE TABLE default.structured_usage_metrics" >/dev/null

  local port
  port="$(find_free_port)"
  local state_dir="${TMPDIR_ROOT}/s3_state"
  local cfg_path="${TMPDIR_ROOT}/s3.toml"
  mkdir -p "${state_dir}"

  cat >"${cfg_path}" <<EOF
[server]
addr = "127.0.0.1"
port = ${port}
grpc_enabled = false
max_body_bytes = 16777216
drain_ms = 5000

[spool]
state_dir = "${state_dir}"
max_bytes = 67108864

[clickhouse]
url = "${CH_URL}"
database = "default"
username = "${CLICKHOUSE_USER}"
compression = "zstd"
async_insert = true
wait_for_async_insert = true
timeout_ms = 1000
allow_private_ips = true
workers = 2

[[pipeline]]
name = "outage_pipe"

[pipeline.filter]
include_metrics = ["app.*"]
include_kinds = ["sum"]

[pipeline.delta]
enabled = true
metrics = ["app.requests.total", "app.bytes.sent"]
initial_value = "keep"
max_series = 100000
stale_ttl_ns = 3600000000000

[pipeline.projection]
table = "structured_usage_metrics"
on_error = "drop_row"
match_metrics = ["app.*"]
match_kinds = ["sum"]

[[pipeline.projection.column]]
name = "event_time"
type = "DateTime"
expr = "timestamp_sec()"

[[pipeline.projection.column]]
name = "entity_id"
type = "UUID"
expr = "uuid(coalesce(attr.entity_id, resource.entity_id))"

[[pipeline.projection.column]]
name = "service_name"
type = "LowCardinality(String)"
expr = "service_name()"

[[pipeline.projection.column]]
name = "metric"
type = "LowCardinality(String)"
expr = "metric_name()"

[[pipeline.projection.column]]
name = "metric_type"
type = "LowCardinality(String)"
expr = "metric_kind_short()"

[[pipeline.projection.column]]
name = "value"
type = "Float64"
expr = "value()"

[[pipeline.projection.column]]
name = "exact_value"
type = "Int64"
expr = "value_int()"

[[pipeline.projection.column]]
name = "label_names"
type = "Array(LowCardinality(String))"
expr = "label_keys()"

[[pipeline.projection.column]]
name = "label_values"
type = "Array(LowCardinality(String))"
expr = "label_values()"

[[pipeline.projection.column]]
name = "labels"
type = "Map(LowCardinality(String), String)"
expr = "labels_map()"
EOF

  start_metrics_agent "${cfg_path}" "${TMPDIR_ROOT}/s3_phase1.log" "${port}"

  log "Scenario 3: pausing ClickHouse container ${CONTAINER_NAME}..."
  docker pause "${CONTAINER_NAME}" >/dev/null
  CONTAINER_PAUSED=1

  local chaos_out
  if ! chaos_out="$("${BS_CHAOS_BIN}" \
    --mode otlp-metrics \
    --url "http://127.0.0.1:${port}/v1/metrics" \
    --workers 4 \
    --requests 80 \
    --fault-pct 25 \
    --series 8 \
    --samples 4 \
    --seed 777 \
    --timeout-ms 10000)"; then
    die "Scenario 3: bs_chaos failed during ClickHouse outage: ${chaos_out}"
  fi

  local chz_before
  chz_before="$(find "${state_dir}" -type f -name '*.chz' | wc -l | tr -d ' ')"
  local disk_records
  disk_records="$(python3 - "${state_dir}" <<'PY'
import os, sys
total = 0
for root, _, files in os.walk(sys.argv[1]):
    for fn in files:
        if fn.endswith(".chz"):
            total += int(fn.split("_")[1])
print(total)
PY
)"
  log "Scenario 3: buffered .chz segments during outage = ${chz_before} (${disk_records} records)"
  if (( chz_before <= 10 )); then
    die "Scenario 3: expected > 10 .chz segments on disk during outage, got ${chz_before}"
  fi

  log "Scenario 3: sending SIGKILL to bloodstream-metrics (pid=${ACTIVE_PID})..."
  kill -9 "${ACTIVE_PID}"
  wait "${ACTIVE_PID}" 2>/dev/null || true
  ACTIVE_PID=""

  log "Scenario 3: unpausing ClickHouse container ${CONTAINER_NAME}..."
  docker unpause "${CONTAINER_NAME}" >/dev/null
  CONTAINER_PAUSED=0
  wait_for_http_ok "${CH_URL}/ping" "ClickHouse HTTP /ping after unpause" 30
  # Allow any request buffered inside the frozen container TCP socket to finish
  # before snapshotting the pre-restart ClickHouse count.
  sleep 1
  local ch_before_restart
  ch_before_restart="$(ch_query "SELECT count() FROM default.structured_usage_metrics")"
  log "Scenario 3: ClickHouse count after unpause, before restart = ${ch_before_restart} (buffered in-flight during docker pause)"

  port="$(find_free_port)"
  sed -i.bak "s/^port = .*/port = ${port}/" "${cfg_path}"
  sed -i.bak "s/^timeout_ms = .*/timeout_ms = 15000/" "${cfg_path}"
  rm -f "${cfg_path}.bak"
  start_metrics_agent "${cfg_path}" "${TMPDIR_ROOT}/s3_phase2.log" "${port}"

  wait_for_metrics_drain "http://127.0.0.1:${port}/metrics" 60 "drained_positive" "outage_pipe"
  local metrics_text
  metrics_text="$(parse_prom_metrics_py "http://127.0.0.1:${port}/metrics")"

  stop_process_expect_zero "bloodstream-metrics (s3 recovery)"

  local chz_after
  chz_after="$(find "${state_dir}" -type f -name '*.chz' | wc -l | tr -d ' ')"
  if (( chz_after != 0 )); then
    die "Scenario 3: expected 0 leftover .chz files after recovery, found ${chz_after}"
  fi

  python3 - "${CH_URL}" "${CLICKHOUSE_USER}" "${CLICKHOUSE_PASSWORD}" "${metrics_text}" "${disk_records}" "${ch_before_restart}" <<'PY'
import re, sys, urllib.request
ch_url, ch_user, ch_pwd, metrics_text, disk_records_s, ch_before_s = sys.argv[1:7]
disk_records = int(disk_records_s)
ch_before = int(ch_before_s)
line_re = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$')
lbl_re = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

written = 0
for raw in metrics_text.splitlines():
    m = line_re.match(raw.strip())
    if not m:
        continue
    labels = {k: v for k, v in lbl_re.findall(m.group(2) or "")}
    if m.group(1) == "bloodstream_metrics_written_points_total" and labels.get("route") == "outage_pipe":
        written += int(round(float(m.group(3))))

req = urllib.request.Request(
    ch_url + "/",
    data=b"SELECT count() FROM default.structured_usage_metrics",
    method="POST",
    headers={"X-ClickHouse-User": ch_user, "X-ClickHouse-Key": ch_pwd},
)
with urllib.request.urlopen(req, timeout=15) as resp:
    ch_after = int(resp.read().decode("utf-8").strip())

assert written > 0, f"expected written > 0 after recovery, got {written}"
assert written == disk_records, f"replayed written {written} != spooled disk_records {disk_records}"
assert ch_after == ch_before + written, (
    f"ClickHouse count {ch_after} != pre_restart({ch_before}) + written({written})"
)
print(
    f"[e2e] Scenario 3 OK: replayed {written}/{disk_records} spooled rows after outage + SIGKILL "
    f"(in_flight_on_unpause={ch_before}, ch_total={ch_after}, 0 leftover .chz files)"
)
PY
}

# ---------------------------------------------------------------------------
# Scenario 4: bloodstream-prw + bs_chaos --mode prw smoke check.
# ---------------------------------------------------------------------------
run_scenario_4() {
  log "=== Scenario 4: bloodstream-prw + bs_chaos --mode prw typed 5-table check ==="
  truncate_otel_tables

  local port
  port="$(find_free_port)"
  local cfg_path="${TMPDIR_ROOT}/s4_prw.toml"
  local log_path="${TMPDIR_ROOT}/s4_prw.log"

  cat >"${cfg_path}" <<EOF
[server]
addr = "127.0.0.1"
port = ${port}
max_body_bytes = 16777216
drain_ms = 5000

[pipeline]
workers = 2
queue_size = 64
batch_max_rows = 1000
batch_max_bytes = 4194304
batch_flush_ms = 500
retry_max_attempts = 5
retry_initial_ms = 200
retry_max_ms = 2000

[sink]
type = "clickhouse"
scope_name = "bloodstream-e2e"
scope_version = "0.1.0"

[clickhouse]
url = "${CH_URL}"
database = "default"
table = "otel_metrics_gauge"
username = "${CLICKHOUSE_USER}"
format = "Native"
compression = "zstd"
async_insert = true
wait_for_async_insert = true
timeout_ms = 15000
allow_private_ips = true
EOF

  ACTIVE_LOG="${log_path}"
  BLOODSTREAM_CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD}" \
    "${BLOODSTREAM_PRW_BIN}" --config "${cfg_path}" >"${log_path}" 2>&1 &
  ACTIVE_PID=$!
  wait_for_http_ok "http://127.0.0.1:${port}/readyz" "bloodstream-prw /readyz" 20

  local chaos_out
  if ! chaos_out="$("${BS_CHAOS_BIN}" \
    --mode prw \
    --url "http://127.0.0.1:${port}/api/v1/write" \
    --workers 4 \
    --requests 60 \
    --fault-pct 25 \
    --series 5 \
    --samples 4 \
    --seed 1234 \
    --timeout-ms 10000)"; then
    die "Scenario 4: bs_chaos failed: ${chaos_out}"
  fi

  local accepted
  accepted="$(printf '%s\n' "${chaos_out}" | awk '/samples_accepted_header:/ {print $2}')"
  [[ -n "${accepted}" ]] || die "Scenario 4: could not parse samples_accepted_header from:\n${chaos_out}"
  (( accepted > 0 )) || die "Scenario 4: expected samples_accepted_header > 0, got ${accepted}"

  # Wait briefly for batcher flush, then drain cleanly via SIGTERM.
  sleep 1
  stop_process_expect_zero "bloodstream-prw (s4)"

  local ch_gauge ch_sum ch_hist ch_exp ch_summary ch_float
  ch_gauge="$(ch_query "SELECT count() FROM default.otel_metrics_gauge")"
  ch_sum="$(ch_query "SELECT count() FROM default.otel_metrics_sum")"
  ch_hist="$(ch_query "SELECT count() FROM default.otel_metrics_histogram")"
  ch_exp="$(ch_query "SELECT count() FROM default.otel_metrics_exponential_histogram")"
  ch_summary="$(ch_query "SELECT count() FROM default.otel_metrics_summary")"
  # Per PRW 2.0 spec, X-Prometheus-Remote-Write-Samples-Written counts float
  # samples (gauge + sum); native histograms are counted in Histograms-Written
  # and inserted into otel_metrics_exponential_histogram.
  ch_float=$(( ch_gauge + ch_sum ))
  if [[ "${ch_float}" != "${accepted}" ]]; then
    die "Scenario 4: ClickHouse float samples ${ch_float} (gauge=${ch_gauge}, sum=${ch_sum}) != samples_accepted_header ${accepted} (hist=${ch_hist}, exp=${ch_exp}, summary=${ch_summary})"
  fi
  if (( ch_gauge == 0 || ch_sum == 0 || ch_exp == 0 )); then
    die "Scenario 4: expected gauge (${ch_gauge}), sum (${ch_sum}), and exp_histogram (${ch_exp}) rows in typed PRW mode"
  fi
  log "Scenario 4 OK: ClickHouse float=${ch_float} == samples_accepted_header=${accepted} (gauge=${ch_gauge}, sum=${ch_sum}, exp_hist=${ch_exp}, hist=${ch_hist}, summary=${ch_summary})"
}

# ---------------------------------------------------------------------------
# Scenario 5: Live OTLP/gRPC (:4317) chaos into real ClickHouse.
# ---------------------------------------------------------------------------
run_scenario_5() {
  log "=== Scenario 5: Live OTLP/gRPC chaos into real ClickHouse ==="
  truncate_otel_tables

  local port
  port="$(find_free_port)"
  local grpc_port
  grpc_port="$(find_distinct_port "${port}")"
  local state_dir="${TMPDIR_ROOT}/s5_grpc_state"
  local cfg_path="${TMPDIR_ROOT}/s5_grpc.toml"
  local log_path="${TMPDIR_ROOT}/s5_grpc.log"
  mkdir -p "${state_dir}"

  cat >"${cfg_path}" <<EOF
[server]
addr = "127.0.0.1"
port = ${port}
grpc_enabled = true
grpc_port = ${grpc_port}
grpc_max_conns = 128
max_body_bytes = 16777216
drain_ms = 5000

[spool]
state_dir = "${state_dir}"
max_bytes = 67108864

[clickhouse]
url = "${CH_URL}"
database = "default"
username = "${CLICKHOUSE_USER}"
compression = "zstd"
async_insert = true
wait_for_async_insert = true
timeout_ms = 15000
allow_private_ips = true
workers = 2
otel_gauge_table = "otel_metrics_gauge"
otel_sum_table = "otel_metrics_sum"
otel_histogram_table = "otel_metrics_histogram"
otel_exp_histogram_table = "otel_metrics_exponential_histogram"
otel_summary_table = "otel_metrics_summary"
EOF

  start_metrics_agent "${cfg_path}" "${log_path}" "${port}"

  local chaos_out
  if ! chaos_out="$("${BS_CHAOS_BIN}" \
    --mode otlp-grpc \
    --url "http://127.0.0.1:${grpc_port}" \
    --workers 6 \
    --requests 150 \
    --fault-pct 30 \
    --series 8 \
    --samples 4 \
    --timeout-ms 10000)"; then
    die "Scenario 5: bs_chaos --mode otlp-grpc failed: ${chaos_out}"
  fi
  log "Scenario 5: bs_chaos --mode otlp-grpc completed"

  wait_for_metrics_drain "http://127.0.0.1:${port}/metrics" 60 "exact" "" "otlp_grpc"
  local metrics_text
  metrics_text="$(parse_prom_metrics_py "http://127.0.0.1:${port}/metrics")"

  stop_process_expect_zero "bloodstream-metrics (s5/otlp-grpc)"

  verify_otel_5tables "Scenario 5 [otlp-grpc]" "otlp_grpc" "${metrics_text}" 1
}

# ---------------------------------------------------------------------------
# Scenario 6: bloodstream-scraper scraping OpenMetrics 1.0 -> real ClickHouse.
# ---------------------------------------------------------------------------
run_scenario_6() {
  log "=== Scenario 6: bloodstream-scraper OpenMetrics 1.0 -> ClickHouse 5 tables ==="
  truncate_otel_tables

  local scraper_port
  scraper_port="$(find_free_port)"
  local target_port
  target_port="$(find_distinct_port "${scraper_port}")"
  local cfg_path="${TMPDIR_ROOT}/s6_scraper.yaml"
  local log_path="${TMPDIR_ROOT}/s6_scraper.log"

  python3 - "${target_port}" <<'PY' >/dev/null 2>&1 &
import http.server, sys

BODY = (
    "# HELP e2e_temp_celsius Current temperature\n"
    "# TYPE e2e_temp_celsius gauge\n"
    'e2e_temp_celsius{room="lab"} 23.5\n'
    "# HELP e2e_requests Total requests\n"
    "# TYPE e2e_requests counter\n"
    'e2e_requests_total{method="GET"} 142\n'
    'e2e_requests_created{method="GET"} 1700000000\n'
    "# HELP e2e_latency_seconds Request latency\n"
    "# TYPE e2e_latency_seconds histogram\n"
    'e2e_latency_seconds_bucket{route="/api",le="0.1"} 3\n'
    'e2e_latency_seconds_bucket{route="/api",le="0.5"} 8\n'
    'e2e_latency_seconds_bucket{route="/api",le="+Inf"} 10\n'
    'e2e_latency_seconds_sum{route="/api"} 2.75\n'
    'e2e_latency_seconds_count{route="/api"} 10\n'
    "# HELP e2e_rpc_seconds RPC duration summary\n"
    "# TYPE e2e_rpc_seconds summary\n"
    'e2e_rpc_seconds{service="auth",quantile="0.5"} 0.02\n'
    'e2e_rpc_seconds{service="auth",quantile="0.99"} 0.15\n'
    'e2e_rpc_seconds_sum{service="auth"} 1.4\n'
    'e2e_rpc_seconds_count{service="auth"} 20\n'
    "# EOF\n"
).encode("utf-8")

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
        self.send_header("Content-Length", str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)
    def log_message(self, format, *args):
        pass

http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
  local target_pid=$!
  wait_for_http_ok "http://127.0.0.1:${target_port}/metrics" "s6 fixture target" 15

  cat >"${cfg_path}" <<EOF
global:
  listen_addr: "127.0.0.1"
  listen_port: ${scraper_port}
  scrape_interval: 1s
  scrape_timeout: 1s
  max_concurrent_scrapes: 4
  drain_ms: 5s
  workers: 2
  queue_size: 32
  batch_max_rows: 1000
  batch_max_bytes: 4MiB
  batch_flush_ms: 500ms
  sink: "clickhouse"

clickhouse:
  url: "${CH_URL}"
  database: "default"
  table: "otel_metrics_gauge"
  username: "${CLICKHOUSE_USER}"
  scope_name: "bloodstream-scraper-e2e"
  scope_version: "0.1.0"
  format: "Native"
  compression: "zstd"
  async_insert: true
  wait_for_async_insert: true
  timeout: 15s
  allow_private_ips: true
  retry_max_attempts: 5
  retry_initial_ms: 200
  retry_max_ms: 2000

scrape_configs:
  - job_name: "e2e-fixture"
    scrape_interval: 1s
    scrape_timeout: 1s
    metrics_path: "/metrics"
    allow_private_ips: true
    static_configs:
      - targets:
          - "127.0.0.1:${target_port}"
EOF

  ACTIVE_LOG="${log_path}"
  BLOODSTREAM_CH_PASSWORD="${CLICKHOUSE_PASSWORD}" \
    "${BLOODSTREAM_SCRAPER_BIN}" --config "${cfg_path}" >"${log_path}" 2>&1 &
  ACTIVE_PID=$!
  wait_for_http_ok "http://127.0.0.1:${scraper_port}/readyz" "bloodstream-scraper /readyz" 20

  local deadline=$((SECONDS + 20))
  local g_cnt=0 s_cnt=0 h_cnt=0 sm_cnt=0
  while (( SECONDS < deadline )); do
    g_cnt="$(ch_query "SELECT count() FROM default.otel_metrics_gauge WHERE MetricName = 'e2e_temp_celsius'")"
    s_cnt="$(ch_query "SELECT count() FROM default.otel_metrics_sum WHERE MetricName = 'e2e_requests_total'")"
    h_cnt="$(ch_query "SELECT count() FROM default.otel_metrics_histogram WHERE MetricName = 'e2e_latency_seconds'")"
    sm_cnt="$(ch_query "SELECT count() FROM default.otel_metrics_summary WHERE MetricName = 'e2e_rpc_seconds'")"
    if (( g_cnt > 0 && s_cnt > 0 && h_cnt > 0 && sm_cnt > 0 )); then
      break
    fi
    sleep 0.5
  done

  local scraper_metrics
  scraper_metrics="$(parse_prom_metrics_py "http://127.0.0.1:${scraper_port}/metrics")"
  stop_process_expect_zero "bloodstream-scraper (s6)"
  kill "${target_pid}" >/dev/null 2>&1 || true
  wait "${target_pid}" 2>/dev/null || true

  if (( g_cnt == 0 || s_cnt == 0 || h_cnt == 0 || sm_cnt == 0 )); then
    die "Scenario 6: missing typed rows in ClickHouse (gauge=${g_cnt}, sum=${s_cnt}, hist=${h_cnt}, summary=${sm_cnt})"
  fi

  local up_cnt
  up_cnt="$(ch_query "SELECT countIf(Value = 1) FROM default.otel_metrics_gauge WHERE MetricName = 'up' AND Attributes['job'] = 'e2e-fixture'")"
  (( up_cnt > 0 )) || die "Scenario 6: expected synthetic up=1 rows in otel_metrics_gauge"

  local hist_check
  hist_check="$(ch_query "SELECT countIf(Count = 10 AND length(ExplicitBounds) = 2 AND length(BucketCounts) = 3) FROM default.otel_metrics_histogram WHERE MetricName = 'e2e_latency_seconds'")"
  (( hist_check > 0 )) || die "Scenario 6: expected reconstructed histogram row with Count=10, 2 bounds, 3 buckets"

  local sum_check
  sum_check="$(ch_query "SELECT countIf(Value = 142 AND IsMonotonic = 1) FROM default.otel_metrics_sum WHERE MetricName = 'e2e_requests_total'")"
  (( sum_check > 0 )) || die "Scenario 6: expected monotonic counter row with Value=142"

  local sm_check
  sm_check="$(ch_query "SELECT countIf(Count = 20 AND length(ValueAtQuantiles.Quantile) = 2) FROM default.otel_metrics_summary WHERE MetricName = 'e2e_rpc_seconds'")"
  (( sm_check > 0 )) || die "Scenario 6: expected summary row with Count=20 and 2 quantiles"

  log "Scenario 6 OK: bloodstream-scraper typed ClickHouse E2E verified (gauge=${g_cnt}, sum=${s_cnt}, hist=${h_cnt}, summary=${sm_cnt}, up=${up_cnt})"
}

main() {
  build_or_check_binaries
  start_clickhouse
  run_scenario_1
  run_scenario_2
  run_scenario_3
  run_scenario_4
  run_scenario_5
  run_scenario_6
  log "ALL 6 REAL CLICKHOUSE E2E SCENARIOS PASSED"
}

main "$@"
