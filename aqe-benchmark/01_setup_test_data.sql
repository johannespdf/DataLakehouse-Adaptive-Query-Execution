-- ============================================================
-- AQE Benchmark: Setup Test Data
-- ============================================================
-- This script creates test data with intentional skew across
-- CSV, Parquet, and Iceberg formats using a Bronze → Silver →
-- Gold medallion structure.
--
-- Run with: spark-sql --master spark://spark:7077 \
--           --conf spark.sql.catalog.demo=org.apache.iceberg.spark.SparkCatalog \
--           --conf spark.sql.catalog.demo.type=hadoop \
--           --conf spark.sql.catalog.demo.warehouse=s3://warehouse/wh/ \
--           --conf spark.sql.catalog.demo.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
--           --conf spark.sql.catalog.demo.s3.endpoint=http://minio:9000 \
--           -f 01_setup_test_data.sql
-- ============================================================

-- ============================================================
-- 1. CLEANUP: Drop existing tables if they exist
-- ============================================================
DROP TABLE IF EXISTS bronze.events_raw;
DROP TABLE IF EXISTS bronze.users_raw;
DROP TABLE IF EXISTS bronze.products_raw;
DROP TABLE IF EXISTS silver.events;
DROP TABLE IF EXISTS silver.users;
DROP TABLE IF EXISTS silver.products;
DROP TABLE IF EXISTS gold.event_summary;
DROP TABLE IF EXISTS gold.user_metrics;
DROP TABLE IF EXISTS gold.product_performance;

-- Drop temporary Hive tables for CSV/Parquet benchmarks
DROP TABLE IF EXISTS default.csv_events;
DROP TABLE IF EXISTS default.csv_users;
DROP TABLE IF EXISTS default.csv_products;
DROP TABLE IF EXISTS default.parquet_events;
DROP TABLE IF EXISTS default.parquet_users;
DROP TABLE IF EXISTS default.parquet_products;

-- Config for local execution
SET spark.sql.adaptive.enabled=false;
SET spark.sql.shuffle.partitions=4;
SET spark.sql.files.maxPartitionBytes=134217728;
SET spark.sql.execution.arrow.pyspark.enabled=false;

-- ============================================================
-- 2. BRONZE LAYER - Iceberg Tables (Raw Data with Skew)
-- ============================================================

-- 2a. Events table - HEAVILY SKEWED on user_id
--     user_id = 1 will have ~20% of all rows (100K out of 500K)
CREATE TABLE bronze.events_raw (
    event_id      BIGINT,
    user_id       INT,
    product_id    INT,
    event_type    STRING,
    event_ts      TIMESTAMP,
    amount        DECIMAL(10, 2),
    region        STRING,
    dt            STRING
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
);

-- Generate skewed event data using range + skew logic
INSERT INTO bronze.events_raw
SELECT
    id AS event_id,
    CASE
        WHEN id % 5 = 0 THEN 1                       -- 20% of rows → user 1
        WHEN id % 10 < 3 THEN (id % 100) + 10        -- spread across users 10-109
        ELSE (id % 1000) + 100                        -- spread across users 100-1099
    END AS user_id,
    (id % 50) + 1 AS product_id,
    CASE (id % 4)
        WHEN 0 THEN 'page_view'
        WHEN 1 THEN 'click'
        WHEN 2 THEN 'add_to_cart'
        ELSE 'purchase'
    END AS event_type,
    timestamp_seconds(unix_timestamp('2025-01-01') + (id % 365) * 86400 + (id % 24) * 3600) AS event_ts,
    ROUND(RAND() * 500, 2) AS amount,
    CASE (id % 5)
        WHEN 0 THEN 'us-east'
        WHEN 1 THEN 'us-west'
        WHEN 2 THEN 'eu-west'
        WHEN 3 THEN 'eu-east'
        ELSE 'ap-south'
    END AS region,
    date_format(date_add(date('2025-01-01'), cast(id % 365 as int)), 'yyyy-MM-dd') AS dt
FROM (
    SELECT id FROM range(1, 500001)
) t;

-- 2b. Users table - moderately skewed on region
CREATE TABLE bronze.users_raw (
    user_id       INT,
    username      STRING,
    email         STRING,
    region        STRING,
    signup_date   DATE,
    tier          STRING,
    is_active     BOOLEAN
) USING iceberg
TBLPROPERTIES ('format-version' = '2');

INSERT INTO bronze.users_raw
SELECT
    user_id,
    CONCAT('user_', user_id) AS username,
    CONCAT('user_', user_id, '@example.com') AS email,
    CASE
        WHEN user_id <= 250 THEN 'us-east'       -- skew: half of users in us-east
        WHEN user_id <= 350 THEN 'us-west'
        WHEN user_id <= 425 THEN 'eu-west'
        WHEN user_id <= 475 THEN 'eu-east'
        ELSE 'ap-south'
    END AS region,
    date_add(date('2024-01-01'), cast(user_id % 365 as int)) AS signup_date,
    CASE (user_id % 3)
        WHEN 0 THEN 'free'
        WHEN 1 THEN 'premium'
        ELSE 'enterprise'
    END AS tier,
    user_id % 7 != 0 AS is_active
FROM (
    SELECT id AS user_id FROM range(1, 501)
) t;

-- 2c. Products table - small dimension table
CREATE TABLE bronze.products_raw (
    product_id    INT,
    product_name  STRING,
    category      STRING,
    subcategory   STRING,
    price         DECIMAL(10, 2),
    cost          DECIMAL(10, 2),
    launch_date   DATE,
    is_active     BOOLEAN
) USING iceberg
TBLPROPERTIES ('format-version' = '2');

INSERT INTO bronze.products_raw
SELECT
    product_id,
    CONCAT('Product_', product_id) AS product_name,
    CASE (product_id % 5)
        WHEN 0 THEN 'Electronics'
        WHEN 1 THEN 'Clothing'
        WHEN 2 THEN 'Home'
        WHEN 3 THEN 'Sports'
        ELSE 'Books'
    END AS category,
    CONCAT('Sub_', product_id % 20) AS subcategory,
    ROUND(10 + RAND() * 490, 2) AS price,
    ROUND(5 + RAND() * 200, 2) AS cost,
    date_add(date('2023-01-01'), cast(product_id % 730 as int)) AS launch_date,
    product_id % 8 != 0 AS is_active
FROM (
    SELECT id AS product_id FROM range(1, 26)
) t;

-- ============================================================
-- 3. EXPORT TO CSV AND PARQUET (for format comparison)
-- ============================================================

-- 3a. Write events to CSV
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/csv/events'
USING csv
OPTIONS (header 'true', delimiter ',')
SELECT * FROM bronze.events_raw;

-- 3b. Write users to CSV
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/csv/users'
USING csv
OPTIONS (header 'true', delimiter ',')
SELECT * FROM bronze.users_raw;

-- 3c. Write products to CSV
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/csv/products'
USING csv
OPTIONS (header 'true', delimiter ',')
SELECT * FROM bronze.products_raw;

-- 3d. Write events to Parquet
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/parquet/events'
USING parquet
SELECT * FROM bronze.events_raw;

-- 3e. Write users to Parquet
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/parquet/users'
USING parquet
SELECT * FROM bronze.users_raw;

-- 3f. Write products to Parquet
INSERT OVERWRITE DIRECTORY '/tmp/benchmark/parquet/products'
USING parquet
SELECT * FROM bronze.products_raw;

-- ============================================================
-- 4. VERIFICATION QUERIES
-- ============================================================

-- Check row counts and skew distribution
SELECT '--- bronze.events_raw row count ---' AS info;
SELECT COUNT(*) AS total_rows FROM bronze.events_raw;

SELECT '--- Skew distribution: top 10 users by event count ---' AS info;
SELECT user_id, COUNT(*) AS event_count
FROM bronze.events_raw
GROUP BY user_id
ORDER BY event_count DESC
LIMIT 10;

SELECT '--- bronze.users_raw row count ---' AS info;
SELECT COUNT(*) AS total_rows FROM bronze.users_raw;

SELECT '--- bronze.products_raw row count ---' AS info;
SELECT COUNT(*) AS total_rows FROM bronze.products_raw;

SELECT '=== SETUP COMPLETE ===' AS status;
