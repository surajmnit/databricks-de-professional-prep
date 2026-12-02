# Day 6 — Spark Shuffle Deep-Dive

## Exam Objectives

This day covers **Section 6: Cost & Performance Optimization** of the Databricks Data Engineer Professional exam, specifically the most expensive operation in Spark: the shuffle. (Check the official exam guide for current section names and weights.)

Understanding shuffle is essential for:
- Identifying why a query is slow (it's often the shuffle)
- Choosing the right number of shuffle partitions
- Recognizing when a broadcast join avoids a shuffle
- Reading Spark UI metrics (shuffle read/write, spill)
- Diagnosing spill and skew

---

## Part 1 — What Is a Shuffle?

### The Core Definition

A **shuffle** redistributes data across partitions (and therefore usually across executors) so that rows that must be processed together end up together. It is expensive because it involves:

1. **Shuffle write:** map tasks partition their output and write it to **local disk**
2. **Network transfer:** reduce tasks fetch their slices from the map outputs (mostly from other executors)
3. **Shuffle read:** reduce tasks read, merge, and process the fetched data

Unlike narrow transformations, where each task works on its own partition independently, a shuffle requires coordination across the whole cluster.

### Why Shuffles Happen

A shuffle occurs when Spark must co-locate data by a key or partitioning scheme:

- **groupBy() / aggregations:** rows with the same key must meet in the same partition
- **join()** (sort-merge / shuffle-hash): matching keys from both sides must be co-located
- **repartition():** data is redistributed
- **distinct() / dropDuplicates():** identical rows must meet
- **sort() / orderBy():** **range partitioning** (a sampling job picks boundaries; each output partition gets one key range). No single task needs all the data.
- **Window functions:** rows are shuffled so each `partitionBy` key lands in one partition. A window with **no** `partitionBy` pulls *all* rows into a single partition.

### Narrow vs Wide: The Shuffle Test

If an output partition needs data from many input partitions, the transformation is wide:
- **Wide:** groupBy, join (except broadcast), repartition, sort, distinct
- **Narrow:** filter, withColumn, select, and `coalesce` to fewer partitions

Shuffles can also be **avoided or removed**: broadcast joins (Part 7), data already partitioned suitably (e.g. bucketed tables), and AQE re-planning at runtime.

---

## Part 2 — Shuffle Write

### How Shuffle Write Works

Each map task partitions its output by the shuffle's partitioner and writes it to **local disk on the executor that ran it**. The reduce stage can only start after the map stage's outputs are available.

```
Stage 0 (map stage)
  Task 0: processes partition 0 -> writes shuffle output
  Task 1: processes partition 1 -> writes shuffle output
  ...
  Task N: processes partition N -> writes shuffle output
```

### What Gets Written

Modern Spark uses **sort-based shuffle**: each map task produces **one data file plus one index file**. The data file holds one contiguous **segment per reduce partition**; the index file records where each segment starts.

- Shuffle files per stage = **2 × number of map tasks** (data + index)
- Example: 100 map tasks × 200 shuffle partitions = **100 data + 100 index files** (not 20,000). Each data file contains 200 segments.
- The **number of shuffle blocks** that reducers must fetch is still **map tasks × reduce partitions** (100 × 200 = 20,000 blocks), which is what makes too many tiny partitions costly.

Shuffle data is compressed by default (`spark.shuffle.compress`).

### Partitioners

The partitioner decides which reduce partition each row goes to:

| Partitioning (DataFrame/SQL) | Used for |
|---|---|
| Hash partitioning | groupBy, distinct, most joins, `repartition(col)` |
| Range partitioning | `orderBy` / `sort` (sampled key ranges) |
| Round-robin | `repartition(n)` |
| Single partition | global aggregates (e.g. `df.count()` final step), windows without `partitionBy` |

(The RDD API has `HashPartitioner` and `RangePartitioner`; DataFrames use Catalyst's equivalent partitionings.)

Hash partitioning is conceptually:
```python
target_partition = non_negative(hash(key)) % num_partitions
```

**Skew:** all rows with the same key go to the same partition, so **a few hot keys with very many rows** create oversized partitions. (High cardinality generally balances well; it is *hot keys* that hurt.)

### Shuffle Write Metrics

In the Spark UI Stages tab (map stage), the **Shuffle Write** columns show:
- **Size / Records written**
- **Write time** (local disk and serialization/compression)

Shuffle write is **local disk work**; network cost shows up on the read side. Write time grows with data volume and with slow local disks. Spilling during the map-side sort adds to it.

### Shuffle Files Persist

Shuffle output stays on the executors' local disks after the stage finishes. That enables:
- **Reuse:** a later job that needs the same shuffle can skip the map stage (shown as *skipped stages* in the UI)
- **Recovery:** if an executor is lost, its shuffle files are lost. Reducers then hit `FetchFailedException`, and Spark **re-runs the affected map tasks** (stage retries, limited by `spark.stage.maxConsecutiveAttempts`)

---

## Part 3 — Shuffle Read

### How Shuffle Read Works

Each reduce task handles **one shuffle partition** and must fetch that partition's segment from **every** map task's output:

```
Stage 1 (reduce stage)
  Task 0: fetches segment 0 from every Stage 0 map output -> processes it
  Task 1: fetches segment 1 from every Stage 0 map output -> processes it
  ...
```

### Local vs Remote Reads

Because each reduce task needs a slice from *every* map task, **most shuffle reads are inherently remote**. With N executors, roughly (N-1)/N of the data comes from other executors. Some blocks are local (same executor), and those are read straight from disk. Spark has a minor locality preference for reduce tasks, but it doesn't change this basic picture.

**High remote reads are normal**, not a locality problem. They become a concern only when fetch time dominates: slow network, huge shuffles, or overloaded executors serving blocks.

### Shuffle Read Metrics

In the Stages tab (reduce stage) and the task table:
- **Shuffle Read Size / Records:** total data read. Compare **Max vs Median** across tasks to spot skew.
- **Remote vs local bytes/blocks fetched**
- **Shuffle read blocked (fetch wait) time:** time tasks spent waiting for shuffle data. High values suggest network or serving-executor bottlenecks.

Column names vary slightly by Spark/Databricks version.

`spark.reducer.maxSizeInFlight` (default 48m) caps how much shuffle data a reduce task fetches concurrently.

---

## Part 4 — Shuffle Partition Count

### The Default: 200

`spark.sql.shuffle.partitions` (default **200**) sets the number of partitions produced by shuffles.

```python
df.groupBy("region").count()   # 200 shuffle partitions by default
spark.conf.set("spark.sql.shuffle.partitions", 400)
```

On some Databricks compute this setting may show `auto`, in which case Databricks chooses the count. Verify on your cluster.

### Sizing Shuffle Partitions

**Rule of thumb:** target **128-256 MB of shuffle data per partition**.

```
partitions ~= shuffle data size / target size (128-256 MB)
```

Worked examples (shuffle data size, not raw input size):
- 10 GB shuffled / 200 partitions = 50 MB each: fine, slightly small
- 10 GB shuffled / 10 partitions = 1 GB each: **spill risk** (OOM in bad cases)
- 100 GB -> roughly 400-800 partitions
- 1 TB -> roughly 4,000-8,000 partitions

Note that map-side **partial aggregation** shrinks what is shuffled, so a "10 GB groupBy" may shuffle far less than 10 GB. Look at the actual **Shuffle Write size** in the UI to size partitions.

### Too Many Shuffle Partitions

| Problem | Impact |
|---|---|
| Tiny shuffle blocks | Map tasks × reduce tasks blocks to fetch, each small and inefficient |
| More tasks | Task scheduling/launch overhead dominates |
| Many empty or tiny tasks | Wasted slots |
| Writing after the shuffle | Produces many small **output** files |

**Exam trap:** setting shuffle partitions far higher than the number of *distinct keys* doesn't help. Most partitions will sit empty (0 bytes, 0 records), and the partitions that do receive data don't get smaller. The cost is purely scheduling/bookkeeping for thousands of empty tasks.

### Too Few Shuffle Partitions

| Problem | Impact |
|---|---|
| Large per-partition data | Spill; OOM risk on executors |
| Low parallelism | Underused cluster |
| Long tail tasks | One big partition delays the stage |

(Skew is a separate problem, caused by hot keys. See Part 6.)

### AQE Partition Coalescing

AQE (enabled by default in recent Spark/Databricks) **coalesces small shuffle partitions at runtime**:

```python
spark.conf.set("spark.sql.adaptive.enabled", True)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", True)
```

Key facts:
- It starts from your configured count (or `spark.sql.adaptive.coalescePartitions.initialPartitionNum`) and can only merge **down**. It **cannot fix too few partitions**, so the configured count is effectively an upper bound.
- `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default 64 MB) is the advisory target size.
- `spark.sql.adaptive.coalescePartitions.minPartitionSize` (default 1 MB) is a lower bound.
- With `spark.sql.adaptive.coalescePartitions.parallelismFirst` = `true` (the OSS default), Spark prioritizes parallelism and can coalesce only down to the *minimum* size rather than the advisory size. Set it to `false` to target the advisory size.

AQE helps, but it is not a substitute for reasonable partition sizing.

---

## Part 5 — Shuffle and Spill

### What Is Spill?

**Spill** happens when a task's **execution memory** isn't enough for the data it must hold (sort buffers, aggregation hash maps, join build data). Spark writes intermediate data to local disk and merges it later. It occurs on both sides of the shuffle: map-side sorting/aggregation and reduce-side aggregation, sort, and join.

Memory is governed by Spark's **unified memory model**:
- `spark.memory.fraction` (default 0.6): share of heap for execution + storage
- `spark.memory.storageFraction` (default 0.5): part of that pool where cached data is protected from eviction by execution
- Each running task gets a fair share of execution memory, so **more concurrent tasks per executor (cores) means less memory per task**

(`spark.shuffle.memoryFraction` belongs to the legacy memory manager from before Spark 1.6, removed in Spark 3.0. **AQE does not change how spill works.**)

### Spill Metrics in the Spark UI

In the stage/task details:
- **Spill (Memory):** size of the spilled data as it was in memory (deserialized)
- **Spill (Disk):** size of the same data as written to disk (serialized/compressed)

**Spill is bad** because:
- Disk I/O is far slower than memory
- Extra serialization and merge work
- Very large spills can fill local disks

Some spill is normal. Persistent, large spill signals partitions that are too big or too little memory per task.

### Reducing Spill

| Cause | Fix |
|---|---|
| Too few shuffle partitions (large partitions) | Increase `spark.sql.shuffle.partitions`, or let AQE coalesce from a higher starting count |
| Skewed/huge partition | Fix the skew (Part 6) |
| Too much memory pressure per task | More memory per core: larger nodes, or fewer concurrent tasks per executor |
| Shuffling more data than needed | Filter and select **before** the shuffle; avoid `SELECT *` |
| Large cached data in storage memory | Unpersist DataFrames you no longer need |
| Python UDF memory pressure | Prefer built-in functions or pandas UDFs (Arrow); raise `memoryOverhead` / `spark.executor.pyspark.memory` |
| High-cardinality groupBy building a huge hash map | More shuffle partitions and/or more memory. (AQE skew-join handling does **not** apply to aggregations.) |

`spark.python.worker.memory` is only the threshold at which Python-side aggregation spills. Raising it doesn't add real memory and can invite OOM.

---

## Part 6 — Shuffle and Data Skew

### How Skew Causes Shuffle Problems

Skew means a **few hot keys hold a large share of rows**, so one reduce partition is far larger than the rest:
- One task reads much more data than the others
- That task takes much longer, so the stage's tail latency dominates
- That task is likely to spill or OOM

**Where skew actually hurts:**
- **Joins** (sort-merge / shuffle-hash), where raw rows for the hot key are shuffled to one reducer
- **Window functions** partitioned by a hot key
- **`repartition(col)` / sort by a skewed column**
- **Non-algebraic aggregations** such as `collect_list` and distinct counts

**Where it usually does not:** `groupBy().count()/sum()/min()/max()`. **Partial aggregation** combines the hot key inside each input partition first, so each map task sends about one row for it.

### Skew Signs in the Spark UI

Open the reduce stage -> **Summary Metrics** and compare **Max vs Median** for:

| Metric | Skew indicator |
|---|---|
| Duration | One task far longer than the median |
| Shuffle Read Size / Records | One task reads far more |
| Spill (Memory/Disk) | One task spills, others don't |
| GC time | One task under heavy GC |

(Input-size imbalance across map tasks indicates *input* skew, e.g. uneven files. That is a different problem from shuffle-key skew.)

### AQE Skew-Join Handling

```python
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", True)   # default true (needs AQE enabled)
```

When AQE detects a skewed partition in a **sort-merge join**, it splits that partition into smaller sub-partitions, and the other side's matching partition is read by each split.

Conditions and limits:
- A partition is treated as skewed only if it is larger than `spark.sql.adaptive.skewJoin.skewedPartitionFactor` (default **5**) × the median partition size **and** larger than `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` (default **256 MB**)
- Splits are sized by `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default 64 MB)
- Applies to **joins only**, not aggregations
- The side that must be preserved by an outer join can't be split
- The defaults target large partitions, so small test data usually won't trigger it

### Other Fixes (in order of simplicity)

1. **Broadcast** the smaller side (no shuffle of the large side at all)
2. **AQE skew-join handling** (above)
3. **Salting** when both sides are large and broadcast isn't possible
4. **Handle the hot key separately** (e.g. filter it out, process it on its own, union the results)

**Do not** "repartition by the skewed column": hash-partitioning by the hot key puts all its rows in one partition, which is exactly the problem.

### Manual Salting for a Join

Salt **both** sides consistently. The large (skewed) side gets a random salt, and the small side is **replicated across every salt value** so a match always exists:

```python
from pyspark.sql.functions import rand, explode, array, lit, concat, col

n_salt = 10

# Large (skewed) side: random salt 0..n_salt-1
df_large_salted = (
    df_large
    .withColumn("salt", (rand() * n_salt).cast("int"))
    .withColumn("key_salted", concat(col("key"), lit("-"), col("salt")))
)

# Small side: one copy of every row for each salt value
df_small_salted = (
    df_small
    .withColumn("salt", explode(array([lit(i) for i in range(n_salt)])))
    .withColumn("key_salted", concat(col("key"), lit("-"), col("salt")))
)

# Join on the salted key
result = df_large_salted.join(df_small_salted, "key_salted")
```

Notes:
- The small side grows by a factor of `n_salt`. If it fits in memory, a broadcast join is simpler.
- The result has duplicate `key`/`salt` columns from both sides. Drop or rename them as needed.
- **Sanity-check** while developing: `result.count()` must equal the unsalted join's count.

**Exam trap:** salting only the large side (or salting the small side with a key unrelated to its real join column) **silently drops most matches**: no error, just far fewer rows than expected. Always compare row counts against the unsalted result (see Day 3's lab).

---

## Part 7 — Broadcast Joins: Avoiding the Shuffle

### How a Broadcast Join Works

If one side is small enough, Spark **broadcasts** it and the large side is joined **without shuffling**:

```python
from pyspark.sql.functions import broadcast

result = df_large.join(broadcast(df_small), "key")
```

Mechanics:
1. The **driver collects** the entire small table into its own heap (Day 4 Step 2d)
2. The driver distributes it to executors (**once per executor**, not per task)
3. Each task builds a hash table and probes it with its partition of the large side. The plan shows `BroadcastExchange` and `BroadcastHashJoin`.

Other shuffles in the query (e.g. a later groupBy) still happen.

### Broadcast Threshold

`spark.sql.autoBroadcastJoinThreshold` (default **10 MB**): if Spark's **estimated size** of a side is at or below the threshold, it broadcasts that side automatically. Otherwise it doesn't. Set it to `-1` to disable auto-broadcast. (There is no "gray zone" band.)

Estimation caveats:
- For Parquet/Delta, the estimate comes from **compressed** file/table statistics, which can badly **underestimate** the in-memory size
- Filters applied before the join are often not reflected unless statistics support it
- **AQE** can convert a sort-merge join to a broadcast join **at runtime** using actual shuffle sizes (`spark.sql.adaptive.autoBroadcastJoinThreshold`; Databricks may use its own default, so check your cluster)

A `broadcast()` **hint** forces the attempt even above the threshold.

### Limits and Rules

- Hard limits: a broadcast table can't exceed about **8 GB / 512 million rows**, and in practice far smaller sides risk memory pressure on the driver and every executor
- Build time is limited by `spark.sql.broadcastTimeout` (default 300s)
- You **cannot broadcast the preserved side of an outer join** (e.g. for a left outer join, only the right side can be broadcast)
- More executors means more copies of the table in total memory

### When NOT to Broadcast

- The side is large or its size is uncertain (driver/executor OOM risk)
- You need to preserve the side that would be broadcast in an outer join
- Repeated use across queries: each new query collects and broadcasts again. Caching the small DataFrame saves only its recomputation, not the broadcast itself.

---

## Cross-References

- **Day 4:** Architecture and the corrected notes (partition counts, driver-side broadcast collect, skew fixes); Day 4 lab Steps 2d, 4, and 6c
- **Day 5:** Plans, Exchange operators, and stage boundaries where shuffles occur
- **Day 7:** Executor memory used during shuffle (sort, aggregation, spill)
- **Day 8:** Spark UI shuffle read/write and spill metrics for diagnosis
- **Day 3:** Broadcast join optimization and the salted-*join* pattern (join-side salting must replicate the small table)
