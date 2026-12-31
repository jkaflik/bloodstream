# Horizontal Scaling, Sharding & High Availability

`bloodstream-scraper` supports two horizontal scaling models — **deterministic Rendezvous hash sharding** and an **external Target Allocator** — while configuring **replica identity strictly separately from shard ownership**.

## Shard Ownership vs. Replica Identity

Two concerns are intentionally decoupled in the `sharding` configuration block:

1. **Shard ownership** determines *which* targets a scraper instance owns:
   - `mode: hash` with `shard_id` (`0 <= shard_id < total_shards`) and `total_shards`.
   - `mode: target_allocator` delegating target assignment to an external Target Allocator identified by an explicit `collector_id`.
2. **Replica identity** (`replica_id`, `replica_label`, `cluster`, `cluster_label`, `external_labels`) determines *how* emitted series are labeled for downstream HA deduplication.

Shard assignment **never** hashes `replica_id`, `cluster`, or `external_labels`. Two HA replicas configured with the same `(shard_id, total_shards)` and distinct `replica_id` values (for example `replica-a` and `replica-b`) scrape the **exact same target subset** independently.

## Option 1: Deterministic Rendezvous Hash Sharding (`mode: hash`)

Bloodstream uses **Rendezvous (Highest Random Weight) hashing** over each target's canonical identity (`job_name`, `url`, sorted labels) using `xxh64`:

- **Deterministic & coordination-free:** Every scraper with the same discovery view and `total_shards` agrees on shard ownership without consensus or gossip.
- **Minimal churn on scale-out/scale-in:** Scaling from `N` to `N + 1` shards reassigns only `~1 / (N + 1)` of targets (compared to `~N / (N + 1)` for naive modulo sharding), keeping counter reset state and staleness emission bounded.
- **Clean HA pairs:** Run two StatefulSets (`bloodstream-scraper-a` with `BLOODSTREAM_REPLICA_ID=a` and `BLOODSTREAM_REPLICA_ID=b`), each with `replicas: N`, `BLOODSTREAM_TOTAL_SHARDS=N`, and `BLOODSTREAM_SHARD_ID` set to the pod ordinal (`0..N-1`).

```yaml
sharding:
  mode: hash
  shard_id: 0            # override per pod with BLOODSTREAM_SHARD_ID
  total_shards: 4        # override with BLOODSTREAM_TOTAL_SHARDS
  replica_id: replica-a  # override per HA group with BLOODSTREAM_REPLICA_ID
  replica_label: __replica__  # or "replica"
  cluster: prod-eu-west-shard-0
  cluster_label: cluster
  external_labels:
    region: eu-west-1
```

## Option 2: External Target Allocator (`mode: target_allocator`)

Compatible with the OpenTelemetry Operator Target Allocator HTTP SD protocol:

```text
GET <target_allocator_url>/jobs/<url_encoded_job_name>/targets?collector_id=<url_encoded_collector_id>
```

Each configured scrape job polls the Target Allocator independently (honoring `X-Prometheus-Refresh-Interval-Seconds`, auth, and pinned TLS CA). Always set an explicit `collector_id` for Target Allocator allocation.

> **Important when combining Target Allocator with Mimir/Cortex HA deduplication:** Collectors receiving *disjoint* target subsets from a Target Allocator must **not** share the same Mimir `cluster` label with different `replica` labels, or Mimir's HA tracker will elect one collector and discard the other collectors' disjoint targets. Either omit `replica_id` when using non-replicated Target Allocator sharding, or give each HA shard pair its own distinct `cluster` value (e.g. `prod-shard-0` vs `prod-shard-1`) with a separate Target Allocator / pool per HA replica!

When the Target Allocator reassigns a target from Collector A to Collector B:
- Collector A's `TargetPoolManager` reconciles the removal and emits staleness markers (`Flags = 1`, `StaleNaN`) for all active scraped series (including classic histogram `_bucket`/`_sum`/`_count` and summary `quantile` series) plus synthetic scrape metrics (`up`, etc.), stamped with Collector A's external labels.
- Collector B reconciles the addition and begins scraping the target under Collector B's external labels.

## How Downstream Deduplication Works

Every exported batch (including removal staleness batches) carries:
- `Attributes[replica_label] = replica_id` (default key `replica`, also supports Mimir's `__replica__`; always overrides any conflicting label so replica identity cannot be spoofed by a target)
- `Attributes[cluster_label] = cluster` (when configured)
- `ResourceAttributes['bloodstream.replica'] = replica_id` and `ResourceAttributes['bloodstream.cluster'] = cluster` (when configured)

### ClickHouse Deduplication

Because HA pairs scrape the same target at independent scrape phases (offset by up to one `scrape_interval`), ClickHouse receives two time-aligned series differing only in `Attributes['replica']`.

#### Query-Time HA Deduplication for Gauges

```sql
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

#### Query-Time HA Deduplication for Cumulative Counters (Reset-Safe)

Always compute per-sample increases with `lagInFrame` **within** a single replica first (handling counter resets where `Value < prev_value` by treating the post-reset value as the increase), sum those increases per time bucket, and then pick one replica per bucket:

```sql
WITH ordered AS (
    SELECT
        ServiceName,
        MetricName,
        Attributes['replica'] AS replica,
        mapFilter((k, v) -> k != 'replica', Attributes) AS labels,
        TimeUnix,
        Value,
        lagInFrame(Value, 1, Value) OVER (
            PARTITION BY ServiceName, MetricName, replica, labels
            ORDER BY TimeUnix
        ) AS prev_value
    FROM otel_metrics_sum
    WHERE MetricName = 'http_requests_total'
      AND TimeUnix >= now() - INTERVAL 1 HOUR
      AND Flags = 0
),
per_replica AS (
    SELECT
        toStartOfInterval(TimeUnix, INTERVAL 60 SECOND) AS bucket,
        ServiceName,
        MetricName,
        replica,
        labels,
        sum(if(Value >= prev_value, Value - prev_value, Value)) / 60.0 AS rps
    FROM ordered
    GROUP BY bucket, ServiceName, MetricName, replica, labels
)
SELECT
    bucket, ServiceName, MetricName, labels,
    argMax(rps, replica) AS rps
FROM per_replica
GROUP BY bucket, ServiceName, MetricName, labels
ORDER BY bucket;
```

### Prometheus Remote Write HA Receivers

- **Grafana Mimir / Cortex:** Enable HA tracking in `limits` (`accept_ha_samples: true`, `ha_cluster_label: cluster`, `ha_replica_label: __replica__` or `replica`) and ensure each HA shard pair uses a unique `cluster` value (`<env>-shard-<id>`) with distinct `replica_id` per replica in that pair.
- **Thanos Receive / Querier:** Configure Thanos Receive with distinct `replica` labels per HA replica (`replica_label: replica`) and pass `--query.replica-label=replica` to Thanos Querier.
- **VictoriaMetrics:** VictoriaMetrics deduplicates series with **identical** label sets within `-dedup.minScrapeInterval`. When exporting to VictoriaMetrics HA, **omit `replica_id`** (leave `replica_id: ""`) so both HA scrapers emit identical label sets and VictoriaMetrics deduplicates them automatically.
