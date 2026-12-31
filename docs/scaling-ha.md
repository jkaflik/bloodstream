# Horizontal Scaling, Sharding & High Availability

`bloodstream-scraper` supports two horizontal scaling models — **deterministic Rendezvous hash sharding** and an **external Target Allocator** — while configuring **replica identity strictly separately from shard ownership**.

## Shard Ownership vs. Replica Identity

Two concerns are intentionally decoupled in the `sharding` configuration block:

1. **Shard ownership** determines *which* targets a scraper instance owns:
   - `mode: hash` with `shard_id` (`0 <= shard_id < total_shards`) and `total_shards`.
   - `mode: target_allocator` delegating target assignment to an external Target Allocator identified by `collector_id`.
2. **Replica identity** (`replica_id`, `replica_label`, `cluster`, `cluster_label`, `external_labels`) determines *how* emitted series are labeled for downstream HA deduplication.

Shard assignment **never** hashes `replica_id`, `cluster`, or `external_labels`. Two HA replicas configured with the same `(shard_id, total_shards)` and distinct `replica_id` values (for example `replica-a` and `replica-b`) scrape the **exact same target subset** independently.

## Option 1: Deterministic Rendezvous Hash Sharding (`mode: hash`)

Bloodstream uses **Rendezvous (Highest Random Weight) hashing** over each target's canonical identity (`job_name`, `url`, sorted labels) using `xxh64`:

- **Deterministic & coordination-free:** Every scraper with the same discovery view and `total_shards` agrees on shard ownership without consensus or gossip.
- **Minimal churn on scale-out/scale-in:** Scaling from `N` to `N + 1` shards reassigns only `~1 / (N + 1)` of targets (compared to `~N / (N + 1)` for naive modulo sharding), keeping counter reset state and staleness emission bounded.
- **Clean HA pairs:** Run two StatefulSets (`bloodstream-scraper-a` with `BLOODSTREAM_REPLICA_ID=a` and `bloodstream-scraper-b` with `BLOODSTREAM_REPLICA_ID=b`), each with `replicas: N`, `BLOODSTREAM_TOTAL_SHARDS=N`, and `BLOODSTREAM_SHARD_ID` set to the pod ordinal (`0..N-1`).

```yaml
sharding:
  mode: hash
  shard_id: 0            # override per pod with BLOODSTREAM_SHARD_ID
  total_shards: 4        # override with BLOODSTREAM_TOTAL_SHARDS
  replica_id: replica-a  # override per HA group with BLOODSTREAM_REPLICA_ID
  replica_label: replica
  cluster: prod-eu-west
  cluster_label: cluster
  external_labels:
    region: eu-west-1
```

## Option 2: External Target Allocator (`mode: target_allocator`)

Compatible with the OpenTelemetry Operator Target Allocator HTTP SD protocol:

```text
GET <target_allocator_url>/jobs/<url_encoded_job_name>/targets?collector_id=<url_encoded_collector_id>
```

Each configured scrape job polls the Target Allocator independently (honoring `X-Prometheus-Refresh-Interval-Seconds`, auth, and pinned TLS CA). When the Target Allocator reassigns a target from Collector A to Collector B:
- Collector A's `TargetPoolManager` reconciles the removal and emits staleness markers (`Flags = 1`, `StaleNaN`) for all active scraped series and synthetic scrape metrics (`up`, etc.), stamped with Collector A's `replica` label.
- Collector B reconciles the addition and begins scraping the target under Collector B's `replica` label.

## How Downstream Deduplication Works

Every exported batch (including removal staleness batches) carries:
- `Attributes[replica_label] = replica_id` (default key `replica`, always overriding any conflicting label so replica identity cannot be spoofed by a target)
- `Attributes[cluster_label] = cluster` (when configured)
- `ResourceAttributes['bloodstream.replica'] = replica_id` and `ResourceAttributes['bloodstream.cluster'] = cluster` (when configured)

### ClickHouse Deduplication

Because HA pairs scrape the same target at independent scrape phases (offset by up to one `scrape_interval`), ClickHouse receives two time-aligned series differing only in `Attributes['replica']`.

#### Query-Time HA Deduplication (Recommended)

Choose one deterministic primary replica per `(cluster, scrape_bucket)` or collapse per time window while stripping `replica` from the grouping key:

```sql
-- Example: deduplicated gauge query across HA replicas in 15s buckets
SELECT
    toStartOfInterval(TimeUnix, INTERVAL 15 SECOND) AS bucket,
    ServiceName,
    MetricName,
    mapFilter((k, v) -> k != 'replica', Attributes) AS labels,
    argMax(Value, (Attributes['replica'], TimeUnix)) AS value
FROM otel_metrics_gauge
WHERE MetricName = 'node_memory_available_bytes'
  AND TimeUnix >= now() - INTERVAL 1 HOUR
  AND Flags = 0
GROUP BY bucket, ServiceName, MetricName, labels
ORDER BY bucket;
```

For cumulative counters (`otel_metrics_sum`), compute `rate()` **within** a single replica first, then collapse across replicas (never mix cumulative raw counter values from two replicas with different start times in the same `rate()` window!):

```sql
-- Example: safe HA counter rate in ClickHouse (rate per replica, then pick preferred replica)
WITH per_replica AS (
    SELECT
        toStartOfInterval(TimeUnix, INTERVAL 60 SECOND) AS bucket,
        ServiceName,
        MetricName,
        Attributes['replica'] AS replica,
        mapFilter((k, v) -> k != 'replica', Attributes) AS labels,
        greatest(0, max(Value) - min(Value)) / 60.0 AS rps
    FROM otel_metrics_sum
    WHERE MetricName = 'http_requests_total'
      AND TimeUnix >= now() - INTERVAL 1 HOUR
      AND Flags = 0
    GROUP BY bucket, ServiceName, MetricName, replica, labels
)
SELECT
    bucket, ServiceName, MetricName, labels,
    argMax(rps, replica) AS rps
FROM per_replica
GROUP BY bucket, ServiceName, MetricName, labels
ORDER BY bucket;
```

### Prometheus Remote Write HA Receivers (Mimir / Thanos Receive / VictoriaMetrics)

When exporting over Remote Write (Milestone 5), configure your downstream receiver's HA deduplication labels to match `cluster_label` and `replica_label` (default `cluster` and `replica`):
- **Grafana Mimir / Cortex:** `ha_tracker.enable_ha_tracker: true`, `ha_tracker.cluster_label: cluster`, `ha_tracker.replica_label: replica`
- **Thanos Receive:** `--receive.replica-header` / `--tsdb.out-of-order.time-window` + Thanos Querier `--query.replica-label=replica`
- **VictoriaMetrics (`vmagent`/`vminsert`):** `-dedup.minScrapeInterval=15s` with identical `cluster` and distinct `replica` labels
