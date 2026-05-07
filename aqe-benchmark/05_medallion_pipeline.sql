-- ============================================================
-- AQE Benchmark: Medallion Pipeline (Bronze → Silver → Gold)
-- ============================================================
-- Tests a full medallion architecture pipeline with AQE ON vs OFF.
-- Each stage writes to Iceberg tables, exercising both read and
-- write paths with AQE optimizations.
--
-- IMPORTANT: Record execution times from Spark UI for each section.
-- ============================================================

-- ============================================================
-- CREATE TABLES IF NOT EXISTS (needed for fresh Spark sessions)
-- ============================================================
CREATE SCHEMA IF NOT EXISTS gold;
CREATE TABLE IF NOT EXISTS gold.event_summary (
  dt STRING, region STRING, event_type STRING,
  total_events BIGINT, total_amount DOUBLE, avg_amount DOUBLE, unique_users BIGINT
) USING iceberg;
CREATE TABLE IF NOT EXISTS gold.user_metrics (
  user_id BIGINT, region STRING, tier STRING,
  total_events BIGINT, total_spent DOUBLE, avg_amount DOUBLE
) USING iceberg;
CREATE TABLE IF NOT EXISTS gold.product_performance (
  product_id BIGINT, product_name STRING, category STRING,
  total_views BIGINT, total_clicks BIGINT, total_purchases BIGINT,
  total_revenue DOUBLE, unique_buyers BIGINT
) USING iceberg;

-- ============================================================
-- CLEANUP: Ensure Gold tables are empty for fresh runs
-- ============================================================
DELETE FROM gold.event_summary WHERE 1=1;
DELETE FROM gold.user_metrics WHERE 1=1;
DELETE FROM gold.product_performance WHERE 1=1;

-- ============================================================
-- SECTION A: AQE DISABLED - Medallion Pipeline
-- ============================================================
-- BENCHMARK_START: MEDALLION_AQE_OFF

SET spark.sql.adaptive.enabled = false;
SET spark.sql.adaptive.coalescePartitions.enabled = false;
SET spark.sql.adaptive.join.enabled = false;
SET spark.sql.adaptive.skewJoin.enabled = false;

-- ---- Stage 1: Bronze → Silver (Clean & Deduplicate) ----
-- BENCHMARK: MEDALLION_AQE_OFF_STAGE1_BRONZE_TO_SILVER
-- Deduplication requires window function shuffle with skew
EXPLAIN FORMATTED
SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt
FROM (
    SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) AS rn
    FROM bronze.events_raw
) deduped
WHERE rn = 1;

SELECT COUNT(*) AS deduplicated_count
FROM (
    SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) AS rn
    FROM bronze.events_raw
) deduped
WHERE rn = 1;
-- BENCHMARK_END: MEDALLION_AQE_OFF_STAGE1_BRONZE_TO_SILVER

-- ---- Stage 2: Silver → Gold Event Summary ----
-- BENCHMARK: MEDALLION_AQE_OFF_STAGE2_GOLD_EVENT_SUMMARY
-- Heavy aggregation on skewed data
EXPLAIN FORMATTED
INSERT INTO gold.event_summary
SELECT
    dt, region, event_type,
    COUNT(*) AS total_events,
    SUM(amount) AS total_amount,
    ROUND(AVG(amount), 2) AS avg_amount,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
GROUP BY dt, region, event_type;

INSERT INTO gold.event_summary
SELECT
    dt, region, event_type,
    COUNT(*) AS total_events,
    SUM(amount) AS total_amount,
    ROUND(AVG(amount), 2) AS avg_amount,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
GROUP BY dt, region, event_type;

SELECT dt, region, event_type, total_events, total_amount, avg_amount, unique_users
FROM gold.event_summary
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_OFF_STAGE2_GOLD_EVENT_SUMMARY

-- ---- Stage 3: Silver → Gold User Metrics ----
-- BENCHMARK: MEDALLION_AQE_OFF_STAGE3_GOLD_USER_METRICS
-- Join events with users, aggregate per user - skew on user_id=1
EXPLAIN FORMATTED
INSERT INTO gold.user_metrics
SELECT
    e.user_id, u.region, u.tier,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_spent,
    ROUND(AVG(e.amount), 2) AS avg_amount
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
GROUP BY e.user_id, u.region, u.tier;

INSERT INTO gold.user_metrics
SELECT
    e.user_id, u.region, u.tier,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_spent,
    ROUND(AVG(e.amount), 2) AS avg_amount
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
GROUP BY e.user_id, u.region, u.tier;

SELECT user_id, region, tier, total_events, total_spent, avg_amount
FROM gold.user_metrics
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_OFF_STAGE3_GOLD_USER_METRICS

-- ---- Stage 4: Silver → Gold Product Performance ----
-- BENCHMARK: MEDALLION_AQE_OFF_STAGE4_GOLD_PRODUCT_PERFORMANCE
-- Multi-join with funnel analysis
EXPLAIN FORMATTED
INSERT INTO gold.product_performance
SELECT
    p.product_id, p.product_name, p.category,
    SUM(CASE WHEN e.event_type = 'page_view' THEN 1 ELSE 0 END) AS total_views,
    SUM(CASE WHEN e.event_type = 'click' THEN 1 ELSE 0 END) AS total_clicks,
    SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
    SUM(CASE WHEN e.event_type = 'purchase' THEN e.amount ELSE 0 END) AS total_revenue,
    COUNT(DISTINCT CASE WHEN e.event_type = 'purchase' THEN e.user_id END) AS unique_buyers
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category;

INSERT INTO gold.product_performance
SELECT
    p.product_id, p.product_name, p.category,
    SUM(CASE WHEN e.event_type = 'page_view' THEN 1 ELSE 0 END) AS total_views,
    SUM(CASE WHEN e.event_type = 'click' THEN 1 ELSE 0 END) AS total_clicks,
    SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
    SUM(CASE WHEN e.event_type = 'purchase' THEN e.amount ELSE 0 END) AS total_revenue,
    COUNT(DISTINCT CASE WHEN e.event_type = 'purchase' THEN e.user_id END) AS unique_buyers
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category;

SELECT product_id, product_name, category, total_views, total_clicks,
       total_purchases, total_revenue, unique_buyers
FROM gold.product_performance
ORDER BY total_revenue DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_OFF_STAGE4_GOLD_PRODUCT_PERFORMANCE

-- ---- Stage 5: Cross-Gold Analysis (Final Dashboard Query) ----
-- BENCHMARK: MEDALLION_AQE_OFF_STAGE5_CROSS_GOLD_ANALYSIS
-- Join multiple gold tables for dashboard - complex query
EXPLAIN FORMATTED
SELECT
    u.region, u.tier, es.dt, es.event_type,
    es.total_events, es.total_amount, es.unique_users,
    pp.total_revenue AS product_revenue,
    ROUND(es.total_amount / NULLIF(es.total_events, 0), 2) AS avg_event_value
FROM gold.event_summary es
JOIN gold.user_metrics u ON es.region = u.region
JOIN gold.product_performance pp ON 1=1
WHERE es.dt >= '2025-06-01'
  AND es.total_amount > 1000
ORDER BY es.total_amount DESC
LIMIT 50;

SELECT
    u.region, u.tier, es.dt, es.event_type,
    es.total_events, es.total_amount, es.unique_users,
    pp.total_revenue AS product_revenue,
    ROUND(es.total_amount / NULLIF(es.total_events, 0), 2) AS avg_event_value
FROM gold.event_summary es
JOIN gold.user_metrics u ON es.region = u.region
JOIN gold.product_performance pp ON 1=1
WHERE es.dt >= '2025-06-01'
  AND es.total_amount > 1000
ORDER BY es.total_amount DESC
LIMIT 50;
-- BENCHMARK_END: MEDALLION_AQE_OFF_STAGE5_CROSS_GOLD_ANALYSIS

-- ---- Full Pipeline Timing Summary (AQE OFF) ----
-- BENCHMARK: MEDALLION_AQE_OFF_TOTAL_PIPELINE
SELECT 'MEDALLION_PIPELINE_AQE_OFF' AS pipeline_run,
       (SELECT COUNT(*) FROM gold.event_summary) AS event_summary_rows,
       (SELECT COUNT(*) FROM gold.user_metrics) AS user_metrics_rows,
       (SELECT COUNT(*) FROM gold.product_performance) AS product_perf_rows;
-- BENCHMARK_END: MEDALLION_AQE_OFF_TOTAL_PIPELINE

-- ============================================================
-- SECTION B: AQE ENABLED - Medallion Pipeline
-- ============================================================
-- BENCHMARK_START: MEDALLION_AQE_ON

-- Clean gold tables for fresh run
DELETE FROM gold.event_summary WHERE 1=1;
DELETE FROM gold.user_metrics WHERE 1=1;
DELETE FROM gold.product_performance WHERE 1=1;

SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.coalescePartitions.enabled = true;
SET spark.sql.adaptive.coalescePartitions.minPartitionSize = 16MB;
SET spark.sql.adaptive.join.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;
SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5.0;
SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB;
SET spark.sql.adaptive.localShuffleReader.enabled = true;

-- ---- Stage 1: Bronze → Silver (Clean & Deduplicate) ----
-- BENCHMARK: MEDALLION_AQE_ON_STAGE1_BRONZE_TO_SILVER
-- AQE coalesces partitions after window function shuffle
EXPLAIN FORMATTED
SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt
FROM (
    SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) AS rn
    FROM bronze.events_raw
) deduped
WHERE rn = 1;

SELECT COUNT(*) AS deduplicated_count
FROM (
    SELECT event_id, user_id, product_id, event_type, event_ts, amount, region, dt,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) AS rn
    FROM bronze.events_raw
) deduped
WHERE rn = 1;
-- BENCHMARK_END: MEDALLION_AQE_ON_STAGE1_BRONZE_TO_SILVER

-- ---- Stage 2: Silver → Gold Event Summary ----
-- BENCHMARK: MEDALLION_AQE_ON_STAGE2_GOLD_EVENT_SUMMARY
-- AQE handles skew in group-by on region/event_type
EXPLAIN FORMATTED
INSERT INTO gold.event_summary
SELECT
    dt, region, event_type,
    COUNT(*) AS total_events,
    SUM(amount) AS total_amount,
    ROUND(AVG(amount), 2) AS avg_amount,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
GROUP BY dt, region, event_type;

INSERT INTO gold.event_summary
SELECT
    dt, region, event_type,
    COUNT(*) AS total_events,
    SUM(amount) AS total_amount,
    ROUND(AVG(amount), 2) AS avg_amount,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
GROUP BY dt, region, event_type;

SELECT dt, region, event_type, total_events, total_amount, avg_amount, unique_users
FROM gold.event_summary
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_ON_STAGE2_GOLD_EVENT_SUMMARY

-- ---- Stage 3: Silver → Gold User Metrics ----
-- BENCHMARK: MEDALLION_AQE_ON_STAGE3_GOLD_USER_METRICS
-- AQE splits skewed user_id=1 partition during join + aggregation
EXPLAIN FORMATTED
INSERT INTO gold.user_metrics
SELECT
    e.user_id, u.region, u.tier,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_spent,
    ROUND(AVG(e.amount), 2) AS avg_amount
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
GROUP BY e.user_id, u.region, u.tier;

INSERT INTO gold.user_metrics
SELECT
    e.user_id, u.region, u.tier,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_spent,
    ROUND(AVG(e.amount), 2) AS avg_amount
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
GROUP BY e.user_id, u.region, u.tier;

SELECT user_id, region, tier, total_events, total_spent, avg_amount
FROM gold.user_metrics
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_ON_STAGE3_GOLD_USER_METRICS

-- ---- Stage 4: Silver → Gold Product Performance ----
-- BENCHMARK: MEDALLION_AQE_ON_STAGE4_GOLD_PRODUCT_PERFORMANCE
-- AQE may broadcast products (small table) for join optimization
EXPLAIN FORMATTED
INSERT INTO gold.product_performance
SELECT
    p.product_id, p.product_name, p.category,
    SUM(CASE WHEN e.event_type = 'page_view' THEN 1 ELSE 0 END) AS total_views,
    SUM(CASE WHEN e.event_type = 'click' THEN 1 ELSE 0 END) AS total_clicks,
    SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
    SUM(CASE WHEN e.event_type = 'purchase' THEN e.amount ELSE 0 END) AS total_revenue,
    COUNT(DISTINCT CASE WHEN e.event_type = 'purchase' THEN e.user_id END) AS unique_buyers
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category;

INSERT INTO gold.product_performance
SELECT
    p.product_id, p.product_name, p.category,
    SUM(CASE WHEN e.event_type = 'page_view' THEN 1 ELSE 0 END) AS total_views,
    SUM(CASE WHEN e.event_type = 'click' THEN 1 ELSE 0 END) AS total_clicks,
    SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
    SUM(CASE WHEN e.event_type = 'purchase' THEN e.amount ELSE 0 END) AS total_revenue,
    COUNT(DISTINCT CASE WHEN e.event_type = 'purchase' THEN e.user_id END) AS unique_buyers
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category;

SELECT product_id, product_name, category, total_views, total_clicks,
       total_purchases, total_revenue, unique_buyers
FROM gold.product_performance
ORDER BY total_revenue DESC
LIMIT 20;
-- BENCHMARK_END: MEDALLION_AQE_ON_STAGE4_GOLD_PRODUCT_PERFORMANCE

-- ---- Stage 5: Cross-Gold Analysis (Final Dashboard Query) ----
-- BENCHMARK: MEDALLION_AQE_ON_STAGE5_CROSS_GOLD_ANALYSIS
-- AQE optimizes join order and strategy for complex multi-table query
EXPLAIN FORMATTED
SELECT
    u.region, u.tier, es.dt, es.event_type,
    es.total_events, es.total_amount, es.unique_users,
    pp.total_revenue AS product_revenue,
    ROUND(es.total_amount / NULLIF(es.total_events, 0), 2) AS avg_event_value
FROM gold.event_summary es
JOIN gold.user_metrics u ON es.region = u.region
JOIN gold.product_performance pp ON 1=1
WHERE es.dt >= '2025-06-01'
  AND es.total_amount > 1000
ORDER BY es.total_amount DESC
LIMIT 50;

SELECT
    u.region, u.tier, es.dt, es.event_type,
    es.total_events, es.total_amount, es.unique_users,
    pp.total_revenue AS product_revenue,
    ROUND(es.total_amount / NULLIF(es.total_events, 0), 2) AS avg_event_value
FROM gold.event_summary es
JOIN gold.user_metrics u ON es.region = u.region
JOIN gold.product_performance pp ON 1=1
WHERE es.dt >= '2025-06-01'
  AND es.total_amount > 1000
ORDER BY es.total_amount DESC
LIMIT 50;
-- BENCHMARK_END: MEDALLION_AQE_ON_STAGE5_CROSS_GOLD_ANALYSIS

-- ---- Full Pipeline Timing Summary (AQE ON) ----
-- BENCHMARK: MEDALLION_AQE_ON_TOTAL_PIPELINE
SELECT 'MEDALLION_PIPELINE_AQE_ON' AS pipeline_run,
       (SELECT COUNT(*) FROM gold.event_summary) AS event_summary_rows,
       (SELECT COUNT(*) FROM gold.user_metrics) AS user_metrics_rows,
       (SELECT COUNT(*) FROM gold.product_performance) AS product_perf_rows;
-- BENCHMARK_END: MEDALLION_AQE_ON_TOTAL_PIPELINE

-- ============================================================
-- SECTION C: Comparative Analysis Queries
-- ============================================================
SELECT '--- Gold Event Summary Stats ---' AS info;
SELECT
    COUNT(*) AS total_rows,
    SUM(total_events) AS all_events,
    SUM(total_amount) AS all_revenue,
    MIN(dt) AS earliest_date,
    MAX(dt) AS latest_date
FROM gold.event_summary;

SELECT '--- Gold User Metrics Stats ---' AS info;
SELECT
    COUNT(*) AS total_users,
    SUM(total_events) AS all_events,
    SUM(total_spent) AS all_spent,
    AVG(avg_amount) AS overall_avg_spend
FROM gold.user_metrics;

SELECT '--- Gold Product Performance Stats ---' AS info;
SELECT
    COUNT(*) AS total_products,
    SUM(total_views) AS all_views,
    SUM(total_clicks) AS all_clicks,
    SUM(total_purchases) AS all_purchases,
    SUM(total_revenue) AS all_revenue
FROM gold.product_performance;

-- ============================================================
-- SUMMARY NOTE:
-- ============================================================
-- Medallion Pipeline AQE Benefits:
--
-- 1. Bronze → Silver (Dedup):
--    - AQE coalesces partitions after window function shuffle
--    - Fewer tasks for the ROW_NUMBER deduplication
--
-- 2. Silver → Gold (Aggregations):
--    - Skew join handling for user_id=1
--    - Partition coalescing after group-by shuffles
--    - Potential broadcast join for dimension tables
--
-- 3. Cross-Gold Analysis:
--    - AQE reoptimizes join order based on actual table sizes
--    - May convert SortMergeJoin to BroadcastHashJoin
--    - Fewer shuffle partitions for the final output
--
-- Record these metrics from Spark UI for comparison:
-- | Metric                        | AQE OFF | AQE ON |
-- |-------------------------------|---------|--------|
-- | Stage 1: Dedup time           |         |        |
-- | Stage 2: Event Summary time   |         |        |
-- | Stage 3: User Metrics time    |         |        |
-- | Stage 4: Product Perf time    |         |        |
-- | Stage 5: Cross-Gold time      |         |        |
-- | Total Pipeline time           |         |        |
-- | Total shuffle read (bytes)    |         |        |
-- | Total tasks executed          |         |        |
