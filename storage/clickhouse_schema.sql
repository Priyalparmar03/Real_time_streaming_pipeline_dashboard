CREATE DATABASE IF NOT EXISTS pipeline;

-- Raw scored aggregates, one row per (symbol, window emission)
CREATE TABLE IF NOT EXISTS pipeline.scored_ticks
(
    symbol          LowCardinality(String),
    window_end_ms   UInt64,
    event_time      DateTime64(3) MATERIALIZED toDateTime64(window_end_ms / 1000, 3),
    mean_price      Float64,
    ret             Float64,
    volatility      Float64,
    volume          Float64,
    anomaly_score   Float64,
    is_anomaly      UInt8
)
ENGINE = MergeTree
ORDER BY (symbol, window_end_ms)
TTL event_time + INTERVAL 30 DAY;   -- keep 30 days of raw scored data

-- 1-minute OHLCV rollup, refreshed incrementally as scored_ticks is written
CREATE MATERIALIZED VIEW IF NOT EXISTS pipeline.ohlcv_1m
ENGINE = AggregatingMergeTree
ORDER BY (symbol, minute)
AS
SELECT
    symbol,
    toStartOfMinute(event_time)      AS minute,
    argMinState(mean_price, window_end_ms) AS open_state,
    maxState(mean_price)             AS high_state,
    minState(mean_price)             AS low_state,
    argMaxState(mean_price, window_end_ms) AS close_state,
    sumState(volume)                 AS volume_state,
    sumState(toUInt64(is_anomaly))   AS anomaly_count_state
FROM pipeline.scored_ticks
GROUP BY symbol, minute;

-- Every individual tick as received from Binance, before windowing/
-- aggregation. Kept separately from scored_ticks (which stores per-window
-- aggregates) so raw trade-level data isn't lost once a window closes.
-- Higher volume than scored_ticks — TTL is intentionally shorter.
CREATE TABLE IF NOT EXISTS pipeline.raw_ticks
(
    symbol          LowCardinality(String),
    price           Float64,
    qty             Float64,
    trade_time_ms   UInt64,
    event_time      DateTime64(3) MATERIALIZED toDateTime64(trade_time_ms / 1000, 3)
)
ENGINE = MergeTree
ORDER BY (symbol, trade_time_ms)
TTL event_time + INTERVAL 7 DAY;   -- raw ticks are high-volume; keep 7 days

-- Structured system/application events: producer connects and
-- reconnects, consumer batch commits, write failures, and anomaly
-- flags. This is the real backing store for the dashboard's Event Log
-- panel — distinct from scored_ticks, which is business data, not logs.
CREATE TABLE IF NOT EXISTS pipeline.pipeline_events
(
    ts              DateTime64(3) DEFAULT now64(3),
    component       LowCardinality(String),   -- 'producer' | 'consumer' | 'scorer' | 'dashboard'
    level           LowCardinality(String),   -- 'system' | 'warn' | 'error' | 'anomaly'
    symbol          LowCardinality(String) DEFAULT '',
    message         String
)
ENGINE = MergeTree
ORDER BY ts
TTL ts + INTERVAL 30 DAY;

