-- ============================================================
-- AQE Benchmark: Parquet Format
-- ============================================================
-- Compares query performance on Parquet files with AQE ON vs OFF.
-- Parquet has column pruning, predicate pushdown, and statistics,
-- so the comparison with CSV highlights how AQE complements format
-- features.
--
-- IMPORTANT: Record execution times from Spark UI for each section.
-- ============================================================

-- ============================================================
-- Setup temporary views for Parquet files (bypass Iceberg default catalog)
-- ============================================================
CREATE OR REPLACE TEMPORARY VIEW parquet_events
USING parquet
OPTIONS (path '/tmp/benchmark/parquet/events');

CREATE OR REPLACE TEMPORARY VIEW parquet_users
USING parquet
OPTIONS (path '/tmp/benchmark/parquet/users');

CREATE OR REPLACE TEMPORARY VIEW parquet_products
USING parquet
OPTIONS (path '/tmp/benchmark/parquet/products');

-- ============================================================
-- SECTION A: AQE DISABLED
-- ============================================================
-- BENCHMARK_START: PARQUET_AQE_OFF

SET spark.sql.adaptive.enabled = false;
SET spark.sql.adaptive.coalescePartitions.enabled = false;
SET spark.sql.adaptive.join.enabled = false;
SET spark.sql.adaptive.skewJoin.enabled = false;

-- ---- Query 1: Simple Aggregation with Skewed Group By ----
-- BENCHMARK: PARQUET_AQE_OFF_Q1_AGGREGATION
-- Expected: Predicate pushdown helps, but shuffle still has 200 partitions
EXPLAIN FORMATTED
SELECT
    user_id,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM parquet_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;

SELECT user_id, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM parquet_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q1_AGGREGATION

-- ---- Query 2: Skew Join (Parquet events JOIN Parquet users) ----
-- BENCHMARK: PARQUET_AQE_OFF_Q2_SKEW_JOIN
-- Expected: Skew on user_id=1 causes straggler tasks
EXPLAIN FORMATTED
SELECT
    u.user_id,
    u.region,
    u.tier,
    COUNT(e.event_id) AS total_events,
    SUM(e.amount) AS total_spent
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;

SELECT u.user_id, u.region, u.tier, COUNT(e.event_id) AS total_events, SUM(e.amount) AS total_spent
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q2_SKEW_JOIN

-- ---- Query 3: Multi-way Join (events JOIN users JOIN products) ----
-- BENCHMARK: PARQUET_AQE_OFF_Q3_MULTI_JOIN
-- Expected: Join strategy fixed at planning time
EXPLAIN FORMATTED
SELECT
    p.category,
    p.product_name,
    u.region,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
JOIN parquet_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;

SELECT p.category, p.product_name, u.region, COUNT(*) AS event_count, SUM(e.amount) AS revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
JOIN parquet_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q3_MULTI_JOIN

-- ---- Query 4: Dynamic Partition Pruning Test ----
-- BENCHMARK: PARQUET_AQE_OFF_Q4_DPP
-- Expected: Without AQE, DPP may not be as effective with runtime filters
-- Filter on small users table should prune regions in events
EXPLAIN FORMATTED
SELECT
    e.region,
    e.event_type,
    COUNT(*) AS event_count,
    SUM(e.amount) AS total_amount
FROM parquet_events e
WHERE e.region IN (
    SELECT region
    FROM parquet_users
    WHERE tier = 'enterprise'
      AND is_active = true
)
GROUP BY e.region, e.event_type
ORDER BY total_amount DESC;

SELECT e.region, e.event_type, COUNT(*) AS event_count, SUM(e.amount) AS total_amount
FROM parquet_events e
WHERE e.region IN (
    SELECT region
    FROM parquet_users
    WHERE tier = 'enterprise'
      AND is_active = true
)
GROUP BY e.region, e.event_type
ORDER BY total_amount DESC;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q4_DPP

-- ---- Query 5: Window Functions with Partitioned Scan ----
-- BENCHMARK: PARQUET_AQE_OFF_Q5_WINDOW
-- Expected: Multiple shuffles with fixed 200 partitions each
EXPLAIN FORMATTED
SELECT
    user_id,
    region,
    event_type,
    amount,
    event_ts,
    ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) AS rn,
    SUM(amount) OVER (PARTITION BY user_id, region) AS user_region_total,
    AVG(amount) OVER (PARTITION BY event_type, region) AS type_region_avg
FROM parquet_events
WHERE event_ts >= TIMESTAMP('2025-03-01')
  AND event_ts < TIMESTAMP('2025-07-01')
ORDER BY user_id, event_ts
LIMIT 200;

SELECT user_id, region, event_type, amount, event_ts,
       ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) AS rn,
       SUM(amount) OVER (PARTITION BY user_id, region) AS user_region_total,
       AVG(amount) OVER (PARTITION BY event_type, region) AS type_region_avg
FROM parquet_events
WHERE event_ts >= TIMESTAMP('2025-03-01')
  AND event_ts < TIMESTAMP('2025-07-01')
ORDER BY user_id, event_ts
LIMIT 200;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q5_WINDOW

-- ---- Query 6: Heavy Skew Join Stress Test ----
-- BENCHMARK: PARQUET_AQE_OFF_Q6_SKEW_STRESS
-- Expected: Worst-case scenario - single task handles user_id=1
EXPLAIN FORMATTED
SELECT
    e.user_id,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_revenue,
    COUNT(DISTINCT e.product_id) AS unique_products,
    COUNT(DISTINCT e.event_type) AS event_type_diversity
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
WHERE u.is_active = true
GROUP BY e.user_id
HAVING COUNT(*) > 100
ORDER BY total_revenue DESC
LIMIT 50;

SELECT e.user_id, COUNT(*) AS total_events, SUM(e.amount) AS total_revenue,
       COUNT(DISTINCT e.product_id) AS unique_products,
       COUNT(DISTINCT e.event_type) AS event_type_diversity
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
WHERE u.is_active = true
GROUP BY e.user_id
HAVING COUNT(*) > 100
ORDER BY total_revenue DESC
LIMIT 50;
-- BENCHMARK_END: PARQUET_AQE_OFF_Q6_SKEW_STRESS

-- ============================================================
-- SECTION B: AQE ENABLED
-- ============================================================
-- BENCHMARK_START: PARQUET_AQE_ON

SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.coalescePartitions.enabled = true;
SET spark.sql.adaptive.coalescePartitions.minPartitionSize = 16MB;
SET spark.sql.adaptive.join.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;
SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5.0;
SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB;
SET spark.sql.adaptive.localShuffleReader.enabled = true;

-- ---- Query 1: Simple Aggregation with Skewed Group By ----
-- BENCHMARK: PARQUET_AQE_ON_Q1_AGGREGATION
-- Expected: AQE reduces partition count from 200 based on actual data size
EXPLAIN FORMATTED
SELECT
    user_id,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM parquet_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;

SELECT user_id, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM parquet_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: PARQUET_AQE_ON_Q1_AGGREGATION

-- ---- Query 2: Skew Join (Parquet events JOIN Parquet users) ----
-- BENCHMARK: PARQUET_AQE_ON_Q2_SKEW_JOIN
-- Expected: AQE splits skewed partition for user_id=1
EXPLAIN FORMATTED
SELECT
    u.user_id,
    u.region,
    u.tier,
    COUNT(e.event_id) AS total_events,
    SUM(e.amount) AS total_spent
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;

SELECT u.user_id, u.region, u.tier, COUNT(e.event_id) AS total_events, SUM(e.amount) AS total_spent
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: PARQUET_AQE_ON_Q2_SKEW_JOIN

-- ---- Query 3: Multi-way Join (events JOIN users JOIN products) ----
-- BENCHMARK: PARQUET_AQE_ON_Q3_MULTI_JOIN
-- Expected: AQE may convert SortMergeJoin to BroadcastHashJoin for products
EXPLAIN FORMATTED
SELECT
    p.category,
    p.product_name,
    u.region,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
JOIN parquet_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;

SELECT p.category, p.product_name, u.region, COUNT(*) AS event_count, SUM(e.amount) AS revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
JOIN parquet_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;
-- BENCHMARK_END: PARQUET_AQE_ON_Q3_MULTI_JOIN

-- ---- Query 4: Dynamic Partition Pruning Test ----
-- BENCHMARK: PARQUET_AQE_ON_Q4_DPP
-- Expected: AQE optimizes runtime filter exchange for better pruning
EXPLAIN FORMATTED
SELECT
    e.region,
    e.event_type,
    COUNT(*) AS event_count,
    SUM(e.amount) AS total_amount
FROM parquet_events e
WHERE e.region IN (
    SELECT region
    FROM parquet_users
    WHERE tier = 'enterprise'
      AND is_active = true
)
GROUP BY e.region, e.event_type
ORDER BY total_amount DESC;

SELECT e.region, e.event_type, COUNT(*) AS event_count, SUM(e.amount) AS total_amount
FROM parquet_events e
WHERE e.region IN (
    SELECT region
    FROM parquet_users
    WHERE tier = 'enterprise'
      AND is_active = true
)
GROUP BY e.region, e.event_type
ORDER BY total_amount DESC;
-- BENCHMARK_END: PARQUET_AQE_ON_Q4_DPP

-- ---- Query 5: Window Functions with Partitioned Scan ----
-- BENCHMARK: PARQUET_AQE_ON_Q5_WINDOW
-- Expected: AQE coalesces shuffle partitions across window operations
EXPLAIN FORMATTED
SELECT
    user_id,
    region,
    event_type,
    amount,
    event_ts,
    ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) AS rn,
    SUM(amount) OVER (PARTITION BY user_id, region) AS user_region_total,
    AVG(amount) OVER (PARTITION BY event_type, region) AS type_region_avg
FROM parquet_events
WHERE event_ts >= TIMESTAMP('2025-03-01')
  AND event_ts < TIMESTAMP('2025-07-01')
ORDER BY user_id, event_ts
LIMIT 200;

SELECT user_id, region, event_type, amount, event_ts,
       ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_ts DESC) AS rn,
       SUM(amount) OVER (PARTITION BY user_id, region) AS user_region_total,
       AVG(amount) OVER (PARTITION BY event_type, region) AS type_region_avg
FROM parquet_events
WHERE event_ts >= TIMESTAMP('2025-03-01')
  AND event_ts < TIMESTAMP('2025-07-01')
ORDER BY user_id, event_ts
LIMIT 200;
-- BENCHMARK_END: PARQUET_AQE_ON_Q5_WINDOW

-- ---- Query 6: Heavy Skew Join Stress Test ----
-- BENCHMARK: PARQUET_AQE_ON_Q6_SKEW_STRESS
-- Expected: AQE handles skew by splitting and using multiple tasks
EXPLAIN FORMATTED
SELECT
    e.user_id,
    COUNT(*) AS total_events,
    SUM(e.amount) AS total_revenue,
    COUNT(DISTINCT e.product_id) AS unique_products,
    COUNT(DISTINCT e.event_type) AS event_type_diversity
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
WHERE u.is_active = true
GROUP BY e.user_id
HAVING COUNT(*) > 100
ORDER BY total_revenue DESC
LIMIT 50;

SELECT e.user_id, COUNT(*) AS total_events, SUM(e.amount) AS total_revenue,
       COUNT(DISTINCT e.product_id) AS unique_products,
       COUNT(DISTINCT e.event_type) AS event_type_diversity
FROM parquet_events e
JOIN parquet_users u ON e.user_id = u.user_id
WHERE u.is_active = true
GROUP BY e.user_id
HAVING COUNT(*) > 100
ORDER BY total_revenue DESC
LIMIT 50;
-- BENCHMARK_END: PARQUET_AQE_ON_Q6_SKEW_STRESS

-- BENCHMARK_END: PARQUET_AQE_ON

-- ============================================================
-- SUMMARY NOTE:
-- ============================================================
-- Parquet vs CSV comparison:
-- - Parquet + AQE should show the best performance
-- - Parquet + no AQE: predicate pushdown helps but shuffle is still static
-- - CSV + AQE: AQE helps with shuffle but no predicate pushdown
-- - CSV + no AQE: worst case overall
--
-- Key metrics to compare from Spark UI:
-- 1. Job execution time per query pair
-- 2. Number of shuffle read/write records
-- 3. Task duration variance (skew handling effectiveness)
-- 4. Bytes read from storage (column pruning in Parquet)
