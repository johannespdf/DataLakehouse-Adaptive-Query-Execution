# AQE Benchmark Suite for Spark + Iceberg Data Lakehouse

This benchmark suite compares query performance with **Adaptive Query Execution (AQE) enabled vs disabled** across CSV, Parquet, and Apache Iceberg formats in a Spark 3.x Data Lakehouse.

## Prerequisites

- Running `spark-iceberg` container (from [docker-spark-iceberg](https://github.com/tabular-io/docker-spark-iceberg))
- Spark SQL CLI or Spark Thrift Server access
- Sufficient cluster resources (recommended: 4+ executors, 2+ cores each)

## Architecture

```
Bronze (Raw) ──→ Silver (Cleaned) ──→ Gold (Aggregated)
     │                  │                    │
     ▼                  ▼                    ▼
  bronze_events     silver_events      gold_event_summary
  bronze_users      silver_users       gold_user_metrics
  bronze_products   silver_products    gold_product_performance
```

## File Overview

| File | Purpose |
|------|---------|
| `01_setup_test_data.sql` | Creates test data with intentional skew across all formats |
| `02_benchmark_csv.sql` | Benchmark queries on CSV format (AQE ON vs OFF) |
| `03_benchmark_parquet.sql` | Benchmark queries on Parquet format (AQE ON vs OFF) |
| `04_benchmark_iceberg.sql` | Benchmark queries on Iceberg format with skew joins and DPP |
| `05_medallion_pipeline.sql` | Full Bronze → Silver → Gold pipeline benchmark |

## How to Run

### Step 1: Set Up Test Data

```bash
docker exec -it spark-iceberg spark-sql \
  --master spark://spark:7077 \
  -f /opt/spark/work-dir/aqe-benchmark/01_setup_test_data.sql
```

Or if running from inside the container:

```bash
docker exec -it spark-iceberg bash
spark-sql -f aqe-benchmark/01_setup_test_data.sql
```

### Step 2: Run Benchmarks

Run each benchmark script. The scripts internally toggle AQE ON/OFF via `SET` commands:

```bash
# CSV benchmarks
spark-sql -f aqe-benchmark/02_benchmark_csv.sql

# Parquet benchmarks
spark-sql -f aqe-benchmark/03_benchmark_parquet.sql

# Iceberg benchmarks
spark-sql -f aqe-benchmark/04_benchmark_iceberg.sql

# Medallion pipeline
spark-sql -f aqe-benchmark/05_medallion_pipeline.sql
```

### Alternative: Using spark-submit with PySpark

```bash
docker exec -it spark-iceberg spark-submit \
  --master spark://spark:7077 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.demo=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.demo.type=rest \
  --conf spark.sql.catalog.demo.uri=http://rest:8181 \
  --conf spark.sql.catalog.demo.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.demo.warehouse=s3://warehouse/wh/ \
  --conf spark.sql.catalog.demo.s3.endpoint=http://minio:9000 \
  --deploy-mode client \
  --class org.apache.spark.sql.hive.thriftserver.SparkSQLCLIDelegate \
  -f aqe-benchmark/04_benchmark_iceberg.sql
```

## How to Collect Timing Results

### Method 1: Spark UI (Recommended)

1. Open Spark UI at `http://localhost:4040` (or the appropriate host)
2. Navigate to the **SQL** tab
3. Find each query by its description or SQL text
4. Record the **Duration** column for each query

For each benchmark section (e.g., `CSV_AQE_OFF_Q1_AGGREGATION` vs `CSV_AQE_ON_Q1_AGGREGATION`), compare:

| Metric | Where to Find |
|--------|---------------|
| Query Duration | SQL tab → Duration column |
| Number of Jobs | SQL tab → Jobs column |
| Shuffle Read Size | SQL tab → Click query → Stages tab |
| Shuffle Write Size | SQL tab → Click query → Stages tab |
| Number of Tasks | Stages tab → Task count |
| Task Duration Variance | Stages tab → Min/Median/Max task duration |

### Method 2: Spark Event Log

If event logging is enabled (default in this setup):

```bash
# Access event logs
docker exec spark-iceberg ls /home/iceberg/spark-events/

# Replay in Spark History Server
# Open http://localhost:18080
```

### Method 3: Programmatic Timing with spark-sql

Wrap queries with timing:

```sql
-- Before query
SELECT unix_timestamp() AS start_time;

-- Your query here...

-- After query
SELECT unix_timestamp() AS end_time;
```

## What to Look for in Spark UI

### 1. Skew Join Handling

**Without AQE:**
- One task takes much longer than others (straggler)
- Task duration distribution is highly skewed
- Look for a single task processing 50%+ of the data

**With AQE:**
- Look for `OptimizedSkewedJoin` in the physical plan
- More uniform task duration distribution
- The skewed partition is split into multiple sub-partitions
- Check for `AQESkewJoin` in the Spark UI stage details

**How to verify:**
- SQL Tab → Click query → Click on the shuffle stage
- Look at the **Task Duration** chart
- AQE ON should show a tighter distribution

### 2. Partition Coalescing

**Without AQE:**
- Fixed 200 shuffle partitions (default `spark.sql.shuffle.partitions`)
- Many tiny tasks for small result sets

**With AQE:**
- Look for `CustomShuffleReader` in the physical plan
- Partition count dynamically reduced based on data size
- Check `spark.sql.adaptive.coalescePartitions.minPartitionNum` effect

**How to verify:**
- SQL Tab → Click query → Stages
- Compare the number of tasks in shuffle stages
- AQE ON should show fewer tasks after coalescing

### 3. Join Strategy Conversion

**Without AQE:**
- SortMergeJoin (SMJ) chosen at planning time
- Shuffle + Sort on both sides

**With AQE:**
- May convert SMJ → BroadcastHashJoin (BHJ)
- Look for `SubqueryBroadcast` or `BroadcastExchange` in the plan
- Small dimension tables (products: 50 rows) are likely broadcasted

**How to verify:**
- SQL Tab → Click query → Details
- Look at the **Physical Plan** section
- Compare `SortMergeJoin` (AQE OFF) vs `BroadcastHashJoin` (AQE ON)

### 4. Dynamic Partition Pruning (DPP)

**What it does:**
- Filters on a dimension table (e.g., `users.tier = 'enterprise'`) are used to prune partitions in the fact table (e.g., `events.dt`) at runtime

**Without AQE:**
- DPP may not be applied or is less effective
- More partitions scanned than necessary

**With AQE:**
- Runtime filter exchange is optimized
- Look for `DynamicPruningExpression` in the EXPLAIN output
- Check SQL tab → "Dynamic Partition Pruning" section

**How to verify:**
- SQL Tab → Click query → Details
- Look for "dynamic partition pruning" in the description
- Compare bytes read from storage (should be lower with DPP)

### 5. Format Comparison Matrix

| Feature | CSV | Parquet | Iceberg |
|---------|-----|---------|---------|
| Column Pruning | No | Yes | Yes |
| Predicate Pushdown | No | Yes | Yes |
| Partition Pruning | No | No | Yes (partition specs) |
| Statistics | No | Yes | Yes (manifests) |
| AQE Skew Join | Yes | Yes | Yes |
| AQE Partition Coalescing | Yes | Yes | Yes |
| AQE Join Conversion | Yes | Yes | Yes |
| DPP | Limited | Yes | Yes (best) |

## Expected Results Summary

### CSV Format
| Scenario | AQE OFF | AQE ON | Improvement |
|----------|---------|--------|-------------|
| Skewed aggregation | Slow, 200 tasks | Faster, coalesced | 20-40% faster |
| Skew join | Straggler task | Split skewed partition | 30-50% faster |
| Multi-join | Fixed SMJ | Possible BHJ | 10-30% faster |

### Parquet Format
| Scenario | AQE OFF | AQE ON | Improvement |
|----------|---------|--------|-------------|
| Skewed aggregation | Medium, 200 tasks | Faster, coalesced | 20-40% faster |
| Skew join | Straggler task | Split skewed partition | 30-50% faster |
| DPP | Limited | Effective | 15-30% faster |

### Iceberg Format
| Scenario | AQE OFF | AQE ON | Improvement |
|----------|---------|--------|-------------|
| Partition scan | Partition pruning only | + AQE coalescing | 20-40% faster |
| Skew join + partitioned | Straggler + partition scan | Both optimized | 40-60% faster |
| DPP + Iceberg | Basic DPP | Optimized DPP + partition specs | 30-50% faster |

## AQE Configuration Reference

The key AQE settings used in these benchmarks:

```properties
# Master switch
spark.sql.adaptive.enabled=true

# Partition coalescing
spark.sql.adaptive.coalescePartitions.enabled=true
spark.sql.adaptive.coalescePartitions.minPartitionNum=4

# Join optimization
spark.sql.adaptive.join.enabled=true

# Skew join handling
spark.sql.adaptive.skewJoin.enabled=true
spark.sql.adaptive.skewJoin.skewedPartitionFactor=5.0

# Target partition size
spark.sql.adaptive.advisoryPartitionSizeInBytes=64MB

# Local shuffle reader
spark.sql.adaptive.localShuffleReader.enabled=true
```

## Tips for Accurate Benchmarking

1. **Warm up the cluster** - Run each query once before timing to avoid cold-cache effects
2. **Clear caches** between AQE ON/OFF runs: `spark.sql("CLEAR CACHE")`
3. **Run multiple iterations** - Average results over 3 runs
4. **Monitor cluster utilization** - Ensure no other jobs are running
5. **Check Spark UI timing** - Wall-clock time in UI is more accurate than client-side timing
6. **Record task-level metrics** - Look at min/max task duration for skew evidence
