-- Real ClickHouse MergeTree DDL for Bloodstream end-to-end integration tests.
-- Column names, order, and types match packages/bs_clickhouse/metrics.blood
-- and the custom projection pipeline in tests/integration/run_clickhouse_e2e.sh.

CREATE TABLE IF NOT EXISTS default.otel_metrics_gauge
(
    ResourceAttributes Map(LowCardinality(String), String),
    ScopeName          String,
    ScopeVersion       String,
    ServiceName        LowCardinality(String),
    MetricName         String,
    MetricDescription  String,
    MetricUnit         String,
    Attributes         Map(LowCardinality(String), String),
    StartTimeUnix      DateTime64(9),
    TimeUnix           DateTime64(9),
    Value              Float64,
    Flags              UInt32
)
ENGINE = MergeTree()
ORDER BY (ServiceName, MetricName, TimeUnix);

CREATE TABLE IF NOT EXISTS default.otel_metrics_sum
(
    ResourceAttributes     Map(LowCardinality(String), String),
    ScopeName              String,
    ScopeVersion           String,
    ServiceName            LowCardinality(String),
    MetricName             String,
    MetricDescription      String,
    MetricUnit             String,
    Attributes             Map(LowCardinality(String), String),
    StartTimeUnix          DateTime64(9),
    TimeUnix               DateTime64(9),
    Value                  Float64,
    Flags                  UInt32,
    AggregationTemporality Int32,
    IsMonotonic            Bool
)
ENGINE = MergeTree()
ORDER BY (ServiceName, MetricName, TimeUnix);

CREATE TABLE IF NOT EXISTS default.otel_metrics_histogram
(
    ResourceAttributes     Map(LowCardinality(String), String),
    ScopeName              String,
    ScopeVersion           String,
    ServiceName            LowCardinality(String),
    MetricName             String,
    MetricDescription      String,
    MetricUnit             String,
    Attributes             Map(LowCardinality(String), String),
    StartTimeUnix          DateTime64(9),
    TimeUnix               DateTime64(9),
    Count                  UInt64,
    Sum                    Float64,
    BucketCounts           Array(UInt64),
    ExplicitBounds         Array(Float64),
    Flags                  UInt32,
    Min                    Float64,
    Max                    Float64,
    AggregationTemporality Int32
)
ENGINE = MergeTree()
ORDER BY (ServiceName, MetricName, TimeUnix);

CREATE TABLE IF NOT EXISTS default.otel_metrics_exponential_histogram
(
    ResourceAttributes     Map(LowCardinality(String), String),
    ScopeName              String,
    ScopeVersion           String,
    ServiceName            LowCardinality(String),
    MetricName             String,
    MetricDescription      String,
    MetricUnit             String,
    Attributes             Map(LowCardinality(String), String),
    StartTimeUnix          DateTime64(9),
    TimeUnix               DateTime64(9),
    Count                  UInt64,
    Sum                    Float64,
    Scale                  Int32,
    ZeroCount              UInt64,
    PositiveOffset         Int32,
    PositiveBucketCounts   Array(UInt64),
    NegativeOffset         Int32,
    NegativeBucketCounts   Array(UInt64),
    Flags                  UInt32,
    Min                    Float64,
    Max                    Float64,
    AggregationTemporality Int32,
    ZeroThreshold          Float64
)
ENGINE = MergeTree()
ORDER BY (ServiceName, MetricName, TimeUnix);

CREATE TABLE IF NOT EXISTS default.otel_metrics_summary
(
    ResourceAttributes Map(LowCardinality(String), String),
    ScopeName          String,
    ScopeVersion       String,
    ServiceName        LowCardinality(String),
    MetricName         String,
    MetricDescription  String,
    MetricUnit         String,
    Attributes         Map(LowCardinality(String), String),
    StartTimeUnix      DateTime64(9),
    TimeUnix           DateTime64(9),
    Count              UInt64,
    Sum                Float64,
    ValueAtQuantiles   Nested(Quantile Float64, Value Float64),
    Flags              UInt32
)
ENGINE = MergeTree()
ORDER BY (ServiceName, MetricName, TimeUnix);

CREATE TABLE IF NOT EXISTS default.structured_usage_metrics
(
    event_time   DateTime,
    entity_id    UUID,
    service_name LowCardinality(String),
    metric       LowCardinality(String),
    metric_type  LowCardinality(String),
    value        Float64,
    exact_value  Int64,
    label_names  Array(LowCardinality(String)),
    label_values Array(LowCardinality(String)),
    labels       Map(LowCardinality(String), String)
)
ENGINE = MergeTree()
ORDER BY (service_name, metric, event_time, entity_id);
