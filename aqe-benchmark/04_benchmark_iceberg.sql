-- ============================================================
-- AQE Benchmark: Apache Iceberg Format
-- ============================================================
-- Tests Iceberg-specific features with AQE ON vs OFF:
-- - Skew joins with partitioned Iceberg tables
-- - Dynamic Partition Pruning (DPP) leveraging Iceberg partition stats
-- - Iceberg metadata optimizations combined with AQE
--
-- IMPORTANT: Record execution times from Spark UI for each section.
-- ============================================================

-- ============================================================
-- SECTION A: AQE DISABLED
-- ============================================================
-- BENCHMARK_START: ICEBERG_AQE_OFF

SET spark.sql.adaptive.enabled = false;
SET spark.sql.adaptive.coalescePartitions.enabled = false;
SET spark.sql.adaptive.join.enabled = false;
SET spark.sql.adaptive.skewJoin.enabled = false;

-- ---- Query 1: Partitioned Scan with Filter (Iceberg partition pruning) ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q1_PARTITION_SCAN
-- Expected: Iceberg partition pruning works, but no AQE partition coalescing
EXPLAIN FORMATTED
SELECT
    dt,
    region,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM bronze.events_raw
WHERE dt >= '2025-04-01'
  AND dt < '2025-07-01'
GROUP BY dt, region
ORDER BY dt, total_amount DESC;

SELECT dt, region, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM bronze.events_raw
WHERE dt >= '2025-04-01'
  AND dt < '2025-07-01'
GROUP BY dt, region
ORDER BY dt, total_amount DESC;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q1_PARTITION_SCAN

-- ---- Query 2: Skew Join with Partitioned Iceberg Table ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q2_SKEW_JOIN_PARTITIONED
-- Expected: Skew on user_id=1; no runtime skew handling
-- Partition pruning on dt reduces data but skew remains
EXPLAIN FORMATTED
SELECT
    e.user_id,
    u.region,
    u.tier,
    e.dt,
    COUNT(*) AS daily_events,
    SUM(e.amount) AS daily_revenue
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
WHERE e.dt >= '2025-03-01'
  AND e.dt < '2025-06-01'
GROUP BY e.user_id, u.region, u.tier, e.dt
ORDER BY daily_revenue DESC
LIMIT 50;

SELECT e.user_id, u.region, u.tier, e.dt,
       COUNT(*) AS daily_events, SUM(e.amount) AS daily_revenue
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
WHERE e.dt >= '2025-03-01'
  AND e.dt < '2025-06-01'
GROUP BY e.user_id, u.region, u.tier, e.dt
ORDER BY daily_revenue DESC
LIMIT 50;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q2_SKEW_JOIN_PARTITIONED

-- ---- Query 3: Dynamic Partition Pruning via Subquery ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q3_DPP
-- Expected: Filter on dimension table (users) drives partition pruning
-- on fact table (events) through the region column
EXPLAIN FORMATTED
SELECT
    e.dt,
    e.region,
    e.event_type,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue
FROM bronze.events_raw e
WHERE e.region IN (
    SELECT DISTINCT region
    FROM bronze.users_raw
    WHERE tier = 'enterprise'
      AND is_active = true
      AND signup_date < DATE('2025-01-01')
)
AND e.dt >= '2025-02-01'
AND e.dt < '2025-08-01'
GROUP BY e.dt, e.region, e.event_type
ORDER BY revenue DESC
LIMIT 100;

SELECT e.dt, e.region, e.event_type, COUNT(*) AS event_count, SUM(e.amount) AS revenue
FROM bronze.events_raw e
WHERE e.region IN (
    SELECT DISTINCT region
    FROM bronze.users_raw
    WHERE tier = 'enterprise'
      AND is_active = true
      AND signup_date < DATE('2025-01-01')
)
AND e.dt >= '2025-02-01'
AND e.dt < '2025-08-01'
GROUP BY e.dt, e.region, e.event_type
ORDER BY revenue DESC
LIMIT 100;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q3_DPP

-- ---- Query 4: DPP with Join and Aggregation ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q4_DPP_JOIN
-- Expected: Multi-level DPP with join conditions
EXPLAIN FORMATTED
SELECT
    p.category,
    e.dt,
    COUNT(*) AS event_count,
    SUM(e.amount) AS total_revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE p.category IN (
    SELECT category
    FROM bronze.products_raw
    WHERE price > 100
      AND is_active = true
)
AND e.dt >= '2025-01-15'
AND e.dt < '2025-05-15'
GROUP BY p.category, e.dt
ORDER BY total_revenue DESC
LIMIT 50;

SELECT p.category, e.dt, COUNT(*) AS event_count, SUM(e.amount) AS total_revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE p.category IN (
    SELECT category
    FROM bronze.products_raw
    WHERE price > 100
      AND is_active = true
)
AND e.dt >= '2025-01-15'
AND e.dt < '2025-05-15'
GROUP BY p.category, e.dt
ORDER BY total_revenue DESC
LIMIT 50;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q4_DPP_JOIN

-- ---- Query 5: Three-Way Join with Skew ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q5_THREE_WAY_SKEW
-- Expected: Worst-case for skew without AQE
EXPLAIN FORMATTED
SELECT
    u.region,
    p.category,
    e.dt,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    AVG(e.amount) AS avg_order_value,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
  AND e.dt >= '2025-03-01'
  AND e.dt < '2025-09-01'
  AND u.is_active = true
  AND p.is_active = true
GROUP BY u.region, p.category, e.dt
ORDER BY revenue DESC
LIMIT 100;

SELECT u.region, p.category, e.dt, COUNT(*) AS event_count,
       SUM(e.amount) AS revenue, AVG(e.amount) AS avg_order_value,
       COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
  AND e.dt >= '2025-03-01'
  AND e.dt < '2025-09-01'
  AND u.is_active = true
  AND p.is_active = true
GROUP BY u.region, p.category, e.dt
ORDER BY revenue DESC
LIMIT 100;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q5_THREE_WAY_SKEW

-- ---- Query 6: Window Functions on Iceberg Partitioned Data ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q6_WINDOW_PARTITIONED
-- Expected: Multiple shuffles without coalescing
EXPLAIN FORMATTED
SELECT
    user_id,
    dt,
    region,
    event_type,
    amount,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY dt) AS cumulative_spend,
    COUNT(*) OVER (PARTITION BY user_id, region) AS user_region_events,
    RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS region_rank
FROM bronze.events_raw
WHERE dt >= '2025-05-01'
  AND dt < '2025-08-01'
  AND amount > 25
ORDER BY user_id, dt
LIMIT 500;

SELECT user_id, dt, region, event_type, amount,
       SUM(amount) OVER (PARTITION BY user_id ORDER BY dt) AS cumulative_spend,
       COUNT(*) OVER (PARTITION BY user_id, region) AS user_region_events,
       RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS region_rank
FROM bronze.events_raw
WHERE dt >= '2025-05-01'
  AND dt < '2025-08-01'
  AND amount > 25
ORDER BY user_id, dt
LIMIT 500;
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q6_WINDOW_PARTITIONED

-- ---- Query 7: Iceberg Time Travel with AQE comparison ----
-- BENCHMARK: ICEBERG_AQE_OFF_Q7_TIME_TRAVEL
-- Expected: Scanning historical snapshots; no AQE optimization
EXPLAIN FORMATTED
SELECT
    COUNT(*) AS total_events,
    SUM(amount) AS total_revenue,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
/* This query uses the latest snapshot - in production,
   you could use: TIMESTAMP AS OF '2025-01-01 00:00:00' */
WHERE dt >= '2025-01-01'
  AND dt < '2025-04-01';

SELECT COUNT(*) AS total_events, SUM(amount) AS total_revenue, COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
  AND dt < '2025-04-01';
-- BENCHMARK_END: ICEBERG_AQE_OFF_Q7_TIME_TRAVEL

-- ============================================================
-- SECTION B: AQE ENABLED
-- ============================================================
-- BENCHMARK_START: ICEBERG_AQE_ON

SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.coalescePartitions.enabled = true;
SET spark.sql.adaptive.coalescePartitions.minPartitionNum = 4;
SET spark.sql.adaptive.join.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;
SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5.0;
SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB;
SET spark.sql.adaptive.localShuffleReader.enabled = true;

-- ---- Query 1: Partitioned Scan with Filter (Iceberg partition pruning) ----
-- BENCHMARK: ICEBERG_AQE_ON_Q1_PARTITION_SCAN
-- Expected: Iceberg partition pruning + AQE coalescing = fewer tasks
EXPLAIN FORMATTED
SELECT
    dt,
    region,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM bronze.events_raw
WHERE dt >= '2025-04-01'
  AND dt < '2025-07-01'
GROUP BY dt, region
ORDER BY dt, total_amount DESC;

SELECT dt, region, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM bronze.events_raw
WHERE dt >= '2025-04-01'
  AND dt < '2025-07-01'
GROUP BY dt, region
ORDER BY dt, total_amount DESC;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q1_PARTITION_SCAN

-- ---- Query 2: Skew Join with Partitioned Iceberg Table ----
-- BENCHMARK: ICEBERG_AQE_ON_Q2_SKEW_JOIN_PARTITIONED
-- Expected: AQE splits skewed user_id=1 partition into multiple tasks
EXPLAIN FORMATTED
SELECT
    e.user_id,
    u.region,
    u.tier,
    e.dt,
    COUNT(*) AS daily_events,
    SUM(e.amount) AS daily_revenue
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
WHERE e.dt >= '2025-03-01'
  AND e.dt < '2025-06-01'
GROUP BY e.user_id, u.region, u.tier, e.dt
ORDER BY daily_revenue DESC
LIMIT 50;

SELECT e.user_id, u.region, u.tier, e.dt,
       COUNT(*) AS daily_events, SUM(e.amount) AS daily_revenue
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
WHERE e.dt >= '2025-03-01'
  AND e.dt < '2025-06-01'
GROUP BY e.user_id, u.region, u.tier, e.dt
ORDER BY daily_revenue DESC
LIMIT 50;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q2_SKEW_JOIN_PARTITIONED

-- ---- Query 3: Dynamic Partition Pruning via Subquery ----
-- BENCHMARK: ICEBERG_AQE_ON_Q3_DPP
-- Expected: AQE + Iceberg DPP = optimal partition filtering
EXPLAIN FORMATTED
SELECT
    e.dt,
    e.region,
    e.event_type,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue
FROM bronze.events_raw e
WHERE e.region IN (
    SELECT DISTINCT region
    FROM bronze.users_raw
    WHERE tier = 'enterprise'
      AND is_active = true
      AND signup_date < DATE('2025-01-01')
)
AND e.dt >= '2025-02-01'
AND e.dt < '2025-08-01'
GROUP BY e.dt, e.region, e.event_type
ORDER BY revenue DESC
LIMIT 100;

SELECT e.dt, e.region, e.event_type, COUNT(*) AS event_count, SUM(e.amount) AS revenue
FROM bronze.events_raw e
WHERE e.region IN (
    SELECT DISTINCT region
    FROM bronze.users_raw
    WHERE tier = 'enterprise'
      AND is_active = true
      AND signup_date < DATE('2025-01-01')
)
AND e.dt >= '2025-02-01'
AND e.dt < '2025-08-01'
GROUP BY e.dt, e.region, e.event_type
ORDER BY revenue DESC
LIMIT 100;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q3_DPP

-- ---- Query 4: DPP with Join and Aggregation ----
-- BENCHMARK: ICEBERG_AQE_ON_Q4_DPP_JOIN
-- Expected: AQE optimizes join strategy + DPP filters Iceberg partitions
EXPLAIN FORMATTED
SELECT
    p.category,
    e.dt,
    COUNT(*) AS event_count,
    SUM(e.amount) AS total_revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE p.category IN (
    SELECT category
    FROM bronze.products_raw
    WHERE price > 100
      AND is_active = true
)
AND e.dt >= '2025-01-15'
AND e.dt < '2025-05-15'
GROUP BY p.category, e.dt
ORDER BY total_revenue DESC
LIMIT 50;

SELECT p.category, e.dt, COUNT(*) AS event_count, SUM(e.amount) AS total_revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE p.category IN (
    SELECT category
    FROM bronze.products_raw
    WHERE price > 100
      AND is_active = true
)
AND e.dt >= '2025-01-15'
AND e.dt < '2025-05-15'
GROUP BY p.category, e.dt
ORDER BY total_revenue DESC
LIMIT 50;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q4_DPP_JOIN

-- ---- Query 5: Three-Way Join with Skew ----
-- BENCHMARK: ICEBERG_AQE_ON_Q5_THREE_WAY_SKEW
-- Expected: AQE handles skew + may broadcast small dimension tables
EXPLAIN FORMATTED
SELECT
    u.region,
    p.category,
    e.dt,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    AVG(e.amount) AS avg_order_value,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
  AND e.dt >= '2025-03-01'
  AND e.dt < '2025-09-01'
  AND u.is_active = true
  AND p.is_active = true
GROUP BY u.region, p.category, e.dt
ORDER BY revenue DESC
LIMIT 100;

SELECT u.region, p.category, e.dt, COUNT(*) AS event_count,
       SUM(e.amount) AS revenue, AVG(e.amount) AS avg_order_value,
       COUNT(DISTINCT e.user_id) AS unique_users
FROM bronze.events_raw e
JOIN bronze.users_raw u ON e.user_id = u.user_id
JOIN bronze.products_raw p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
  AND e.dt >= '2025-03-01'
  AND e.dt < '2025-09-01'
  AND u.is_active = true
  AND p.is_active = true
GROUP BY u.region, p.category, e.dt
ORDER BY revenue DESC
LIMIT 100;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q5_THREE_WAY_SKEW

-- ---- Query 6: Window Functions on Iceberg Partitioned Data ----
-- BENCHMARK: ICEBERG_AQE_ON_Q6_WINDOW_PARTITIONED
-- Expected: AQE coalesces shuffle partitions across windows
EXPLAIN FORMATTED
SELECT
    user_id,
    dt,
    region,
    event_type,
    amount,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY dt) AS cumulative_spend,
    COUNT(*) OVER (PARTITION BY user_id, region) AS user_region_events,
    RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS region_rank
FROM bronze.events_raw
WHERE dt >= '2025-05-01'
  AND dt < '2025-08-01'
  AND amount > 25
ORDER BY user_id, dt
LIMIT 500;

SELECT user_id, dt, region, event_type, amount,
       SUM(amount) OVER (PARTITION BY user_id ORDER BY dt) AS cumulative_spend,
       COUNT(*) OVER (PARTITION BY user_id, region) AS user_region_events,
       RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS region_rank
FROM bronze.events_raw
WHERE dt >= '2025-05-01'
  AND dt < '2025-08-01'
  AND amount > 25
ORDER BY user_id, dt
LIMIT 500;
-- BENCHMARK_END: ICEBERG_AQE_ON_Q6_WINDOW_PARTITIONED

-- ---- Query 7: Iceberg Time Travel with AQE ----
-- BENCHMARK: ICEBERG_AQE_ON_Q7_TIME_TRAVEL
-- Expected: AQE optimizes shuffle for historical scan
EXPLAIN FORMATTED
SELECT
    COUNT(*) AS total_events,
    SUM(amount) AS total_revenue,
    COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
  AND dt < '2025-04-01';

SELECT COUNT(*) AS total_events, SUM(amount) AS total_revenue, COUNT(DISTINCT user_id) AS unique_users
FROM bronze.events_raw
WHERE dt >= '2025-01-01'
  AND dt < '2025-04-01';
-- BENCHMARK_END: ICEBERG_AQE_ON_Q7_TIME_TRAVEL

-- BENCHMARK_END: ICEBERG_AQE_ON

-- ============================================================
-- SUMMARY NOTE:
-- ============================================================
-- Iceberg + AQE synergies to look for in Spark UI:
--
-- 1. Partition Pruning:
--    - Check "Input/Bytes" in SQL tab - Iceberg pruning should reduce bytes
--    - Compare AQE ON vs OFF for partition scans
--
-- 2. Skew Join Handling:
--    - Look at task duration distribution in stages
--    - AQE ON should show more uniform task times
--    - Check for "OptimizedSkewedJoin" in physical plan
--
-- 3. Dynamic Partition Pruning:
--    - Look for "SubqueryBroadcast" or "DynamicPruningExpression" in EXPLAIN
--    - DPP reduces rows read from fact table partitions
--    - Check SQL tab's "Dynamic Partition Pruning" metrics
--
-- 4. Join Strategy Conversion:
--    - AQE may convert SortMergeJoin → BroadcastHashJoin
--    - Look for "BroadcastExchange" in the AQE ON physical plan
--    - Compare shuffle read bytes (should drop with BHJ)
--
-- 5. Partition Coalescing:
--    - Compare number of tasks between AQE ON/OFF
--    - AQE ON should show fewer tasks after coalescing
