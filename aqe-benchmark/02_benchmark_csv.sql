-- ============================================================
-- AQE Benchmark: CSV Format
-- ============================================================
-- Compares query performance on CSV files with AQE ON vs OFF.
-- CSV has no statistics, column pruning, or predicate pushdown,
-- so AQE's runtime optimizations are especially impactful.
--
-- IMPORTANT: Record execution times from Spark UI for each
-- section (AQE OFF vs AQE ON) and compare.
-- ============================================================

-- ============================================================
-- Setup temporary views for CSV files (bypass Iceberg default catalog)
-- ============================================================
CREATE OR REPLACE TEMPORARY VIEW csv_events
USING csv
OPTIONS (path '/tmp/benchmark/csv/events', header 'true', inferSchema 'true');

CREATE OR REPLACE TEMPORARY VIEW csv_users
USING csv
OPTIONS (path '/tmp/benchmark/csv/users', header 'true', inferSchema 'true');

CREATE OR REPLACE TEMPORARY VIEW csv_products
USING csv
OPTIONS (path '/tmp/benchmark/csv/products', header 'true', inferSchema 'true');

-- ============================================================
-- SECTION A: AQE DISABLED
-- ============================================================
-- BENCHMARK_START: CSV_AQE_OFF

SET spark.sql.adaptive.enabled = false;
SET spark.sql.adaptive.coalescePartitions.enabled = false;
SET spark.sql.adaptive.join.enabled = false;
SET spark.sql.adaptive.skewJoin.enabled = false;

-- ---- Query 1: Simple Aggregation with Skewed Group By ----
-- BENCHMARK: CSV_AQE_OFF_Q1_AGGREGATION
-- Expected: Many small partitions due to fixed shuffle partitions (200)
EXPLAIN FORMATTED
SELECT
    user_id,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM csv_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;

SELECT user_id, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM csv_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: CSV_AQE_OFF_Q1_AGGREGATION

-- ---- Query 2: Skew Join (CSV events JOIN CSV users) ----
-- BENCHMARK: CSV_AQE_OFF_Q2_SKEW_JOIN
-- Expected: Struggles with data skew; one task processes user_id=1
EXPLAIN FORMATTED
SELECT
    u.user_id,
    u.region,
    u.tier,
    COUNT(e.event_id) AS total_events,
    SUM(e.amount) AS total_spent
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;

SELECT u.user_id, u.region, u.tier, COUNT(e.event_id) AS total_events, SUM(e.amount) AS total_spent
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: CSV_AQE_OFF_Q2_SKEW_JOIN

-- ---- Query 3: Multi-way Join (events JOIN users JOIN products) ----
-- BENCHMARK: CSV_AQE_OFF_Q3_MULTI_JOIN
-- Expected: Fixed join strategy chosen without runtime stats
EXPLAIN FORMATTED
SELECT
    p.category,
    p.product_name,
    u.region,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
JOIN csv_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;

SELECT p.category, p.product_name, u.region, COUNT(*) AS event_count, SUM(e.amount) AS revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
JOIN csv_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;
-- BENCHMARK_END: CSV_AQE_OFF_Q3_MULTI_JOIN

-- ---- Query 4: Complex Aggregation with Window Functions ----
-- BENCHMARK: CSV_AQE_OFF_Q4_WINDOW
-- Expected: Multiple shuffles without partition coalescing
EXPLAIN FORMATTED
SELECT
    user_id,
    event_type,
    amount,
    event_ts,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY event_ts) AS running_total,
    COUNT(*) OVER (PARTITION BY user_id) AS user_event_count,
    AVG(amount) OVER (PARTITION BY event_type) AS event_type_avg
FROM csv_events
WHERE amount > 50
ORDER BY user_id, event_ts
LIMIT 100;

SELECT user_id, event_type, amount, event_ts,
       SUM(amount) OVER (PARTITION BY user_id ORDER BY event_ts) AS running_total,
       COUNT(*) OVER (PARTITION BY user_id) AS user_event_count,
       AVG(amount) OVER (PARTITION BY event_type) AS event_type_avg
FROM csv_events
WHERE amount > 50
ORDER BY user_id, event_ts
LIMIT 100;
-- BENCHMARK_END: CSV_AQE_OFF_Q4_WINDOW

-- ---- Query 5: Large Range Scan with Filter ----
-- BENCHMARK: CSV_AQE_OFF_Q5_RANGE_FILTER
-- Expected: Full scan of CSV (no predicate pushdown)
EXPLAIN FORMATTED
SELECT
    region,
    event_type,
    COUNT(*) AS cnt,
    SUM(amount) AS total,
    MIN(amount) AS min_amt,
    MAX(amount) AS max_amt
FROM csv_events
WHERE event_ts >= TIMESTAMP('2025-06-01')
  AND event_ts < TIMESTAMP('2025-09-01')
  AND amount BETWEEN 10 AND 200
GROUP BY region, event_type
ORDER BY cnt DESC;

SELECT region, event_type, COUNT(*) AS cnt, SUM(amount) AS total, MIN(amount) AS min_amt, MAX(amount) AS max_amt
FROM csv_events
WHERE event_ts >= TIMESTAMP('2025-06-01')
  AND event_ts < TIMESTAMP('2025-09-01')
  AND amount BETWEEN 10 AND 200
GROUP BY region, event_type
ORDER BY cnt DESC;
-- BENCHMARK_END: CSV_AQE_OFF_Q5_RANGE_FILTER

-- ============================================================
-- SECTION B: AQE ENABLED
-- ============================================================
-- BENCHMARK_START: CSV_AQE_ON

SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.coalescePartitions.enabled = true;
SET spark.sql.adaptive.coalescePartitions.minPartitionSize = 16MB;
SET spark.sql.adaptive.join.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;
SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5.0;
SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 64MB;
SET spark.sql.adaptive.localShuffleReader.enabled = true;

-- ---- Query 1: Simple Aggregation with Skewed Group By ----
-- BENCHMARK: CSV_AQE_ON_Q1_AGGREGATION
-- Expected: AQE coalesces partitions after first shuffle
EXPLAIN FORMATTED
SELECT
    user_id,
    COUNT(*) AS event_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount
FROM csv_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;

SELECT user_id, COUNT(*) AS event_count, SUM(amount) AS total_amount, AVG(amount) AS avg_amount
FROM csv_events
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 20;
-- BENCHMARK_END: CSV_AQE_ON_Q1_AGGREGATION

-- ---- Query 2: Skew Join (CSV events JOIN CSV users) ----
-- BENCHMARK: CSV_AQE_ON_Q2_SKEW_JOIN
-- Expected: AQE detects skew on user_id=1 and splits the skewed partition
EXPLAIN FORMATTED
SELECT
    u.user_id,
    u.region,
    u.tier,
    COUNT(e.event_id) AS total_events,
    SUM(e.amount) AS total_spent
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;

SELECT u.user_id, u.region, u.tier, COUNT(e.event_id) AS total_events, SUM(e.amount) AS total_spent
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
GROUP BY u.user_id, u.region, u.tier
ORDER BY total_spent DESC
LIMIT 20;
-- BENCHMARK_END: CSV_AQE_ON_Q2_SKEW_JOIN

-- ---- Query 3: Multi-way Join (events JOIN users JOIN products) ----
-- BENCHMARK: CSV_AQE_ON_Q3_MULTI_JOIN
-- Expected: AQE may convert SMJ to Broadcast Hash Join for small dimension
EXPLAIN FORMATTED
SELECT
    p.category,
    p.product_name,
    u.region,
    COUNT(*) AS event_count,
    SUM(e.amount) AS revenue,
    COUNT(DISTINCT e.user_id) AS unique_users
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
JOIN csv_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;

SELECT p.category, p.product_name, u.region, COUNT(*) AS event_count, SUM(e.amount) AS revenue, COUNT(DISTINCT e.user_id) AS unique_users
FROM csv_events e
JOIN csv_users u ON e.user_id = u.user_id
JOIN csv_products p ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category, p.product_name, u.region
ORDER BY revenue DESC
LIMIT 30;
-- BENCHMARK_END: CSV_AQE_ON_Q3_MULTI_JOIN

-- ---- Query 4: Complex Aggregation with Window Functions ----
-- BENCHMARK: CSV_AQE_ON_Q4_WINDOW
-- Expected: AQE coalesces multiple shuffle partitions into fewer tasks
EXPLAIN FORMATTED
SELECT
    user_id,
    event_type,
    amount,
    event_ts,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY event_ts) AS running_total,
    COUNT(*) OVER (PARTITION BY user_id) AS user_event_count,
    AVG(amount) OVER (PARTITION BY event_type) AS event_type_avg
FROM csv_events
WHERE amount > 50
ORDER BY user_id, event_ts
LIMIT 100;

SELECT user_id, event_type, amount, event_ts,
       SUM(amount) OVER (PARTITION BY user_id ORDER BY event_ts) AS running_total,
       COUNT(*) OVER (PARTITION BY user_id) AS user_event_count,
       AVG(amount) OVER (PARTITION BY event_type) AS event_type_avg
FROM csv_events
WHERE amount > 50
ORDER BY user_id, event_ts
LIMIT 100;
-- BENCHMARK_END: CSV_AQE_ON_Q4_WINDOW

-- ---- Query 5: Large Range Scan with Filter ----
-- BENCHMARK: CSV_AQE_ON_Q5_RANGE_FILTER
-- Expected: Partition coalescing reduces task count for filtered results
EXPLAIN FORMATTED
SELECT
    region,
    event_type,
    COUNT(*) AS cnt,
    SUM(amount) AS total,
    MIN(amount) AS min_amt,
    MAX(amount) AS max_amt
FROM csv_events
WHERE event_ts >= TIMESTAMP('2025-06-01')
  AND event_ts < TIMESTAMP('2025-09-01')
  AND amount BETWEEN 10 AND 200
GROUP BY region, event_type
ORDER BY cnt DESC;

SELECT region, event_type, COUNT(*) AS cnt, SUM(amount) AS total, MIN(amount) AS min_amt, MAX(amount) AS max_amt
FROM csv_events
WHERE event_ts >= TIMESTAMP('2025-06-01')
  AND event_ts < TIMESTAMP('2025-09-01')
  AND amount BETWEEN 10 AND 200
GROUP BY region, event_type
ORDER BY cnt DESC;
-- BENCHMARK_END: CSV_AQE_ON_Q5_RANGE_FILTER

-- BENCHMARK_END: CSV_AQE_ON

-- ============================================================
-- SUMMARY NOTE:
-- ============================================================
-- To collect results, compare the following from Spark UI:
-- 1. Job durations for each BENCHMARK section
-- 2. Number of tasks (AQE ON should show fewer after coalescing)
-- 3. Task duration distribution (AQE ON should show less variance
--    due to skew join handling)
-- 4. Shuffle read/write bytes (AQE ON may reduce with BHJ conversion)
