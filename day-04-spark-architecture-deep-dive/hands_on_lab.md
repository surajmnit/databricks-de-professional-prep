# Day 4 — Hands-On Lab: Spark Architecture Deep-Dive

## Lab Objectives

1. Observe the Job / Stage / Task hierarchy in the Spark UI, and see how AQE changes what you observe
2. Distinguish a driver OOM from a `maxResultSize` failure, and see that a broadcast is collected at the driver
3. Understand executor memory pressure: too few partitions (a bad `coalesce`) and cache behavior
4. Reproduce data skew, see why `groupBy().count()` doesn't show it, and fix a skewed join three ways (broadcast, AQE, salting)
5. Inspect executor registration and configuration, and see where Python code actually runs
6. Confirm how partition counts arise for `range`, file reads, `repartition`, and `coalesce`

**Compute requirements:** this lab uses `df.rdd`, `sparkContext`, Py4J, and the Spark UI. Use a small **classic all-purpose cluster in dedicated (single-user) access mode**. As far as I know, serverless compute and Databricks Free Edition don't expose the Spark UI or these APIs, and shared access mode restricts them. Verify against your workspace.

**Reading the UI:** open the cluster/compute page -> **Spark UI**. Use the **Jobs**, **Stages**, **SQL/DataFrame**, **Storage**, **Executors**, and **Environment** tabs.

---

## Step 0 — Setup

```python
from pyspark.sql import functions as F

sc = spark.sparkContext

# Remember original values so you can restore them at the end of the lab
CONF_KEYS = [
    "spark.sql.adaptive.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.files.maxPartitionBytes",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
]
ORIG_CONFS = {k: spark.conf.get(k, None) for k in CONF_KEYS}
print(ORIG_CONFS)

def restore_confs():
    for k, v in ORIG_CONFS.items():
        if v is not None:
            spark.conf.set(k, v)

# AQE re-plans at runtime, which changes stage/task counts and can add extra
# jobs in the UI. Turn it OFF so Steps 1, 4 and 6 show the "textbook" numbers.
spark.conf.set("spark.sql.adaptive.enabled", "false")
```

---

## Step 1 — Observe the Job/Stage/Task Hierarchy

**Objective:** confirm that actions create Jobs, shuffle boundaries create Stages, and partitions create Tasks.

### 1a. One query, two stages

```python
# Exactly 20 partitions and NO shuffle: range(start, end, step, numPartitions)
df = spark.range(0, 1000, 1, 20)
print(f"Partitions: {df.rdd.getNumPartitions()}")

# Narrow transformation: same stage
df_filtered = df.filter(F.col("id") % 2 == 0)

# Wide transformation: new stage boundary
df_grouped = df_filtered.groupBy((F.col("id") % 10).alias("bucket")).count()

# Action: triggers execution
result = df_grouped.collect()
print(result[:3])
```

**What to observe (Spark UI, AQE off):**
- **Jobs tab:** 1 Job with 2 Stages.
- **Stage 0:** 20 tasks (one per partition). It runs range -> filter -> *partial* aggregation, then writes shuffle output.
- **Stage 1:** as many tasks as `spark.sql.shuffle.partitions` (200 by default; if your compute reports `auto`, Databricks chooses). It runs the final aggregation and returns results to the driver. Most of these tasks process no rows, since there are only 10 keys.

**Why `spark.range(0, 1000, 1, 20)` and not `spark.range(1000).repartition(20)`?** `repartition()` is itself a shuffle, so that version has an extra stage (range -> shuffle -> filter/partial agg -> shuffle -> final agg = **3 stages**, not 2). Try it and compare.

### 1b. Read the plan

```python
df_grouped.explain()              # classic tree
df_grouped.explain("formatted")   # numbered operators + details
```

**What to observe:**
- Read the tree **bottom to top**: Range -> Filter -> Project -> `HashAggregate (partial_count)` -> **Exchange** -> `HashAggregate (count)`.
- The **Exchange** is the stage boundary. Everything below it is Stage 0; the final `HashAggregate` is Stage 1.
- `*(1)` and `*(2)` mark separate whole-stage-codegen stages, which match the two Spark stages here. (`formatted` mode doesn't use this prefix.)

### 1c. Multiple actions = multiple independent Jobs

```python
job1_count = df_filtered.count()                 # Job
job2_collect = df_grouped.collect()              # Job
df_grouped.foreach(lambda row: None)             # Job

print("Jobs tab: 3 NEW jobs (4 in total with Step 1a). Nothing is cached between them.")
```

Each action re-executes the lineage from the source. Each job here has 2 stages, because `DataFrame.count()` is internally a partial + final aggregation.

### 1d. One action can create more than one Job

```python
spark.range(0, 1000, 1, 20).orderBy(F.desc("id")).collect()
```

**What to observe:** usually **two jobs**: a small *sampling* job (to choose range-partition boundaries for the sort) and then the main job. The Day 4 rule "action = Job" means *at least* one job.

### 1e. What AQE changes (optional)

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
df_grouped.collect()
spark.conf.set("spark.sql.adaptive.enabled", "false")
```

With AQE on, expect far fewer tasks in the final stage (small shuffle partitions get coalesced), skipped stages, and possibly additional job entries in the Jobs tab. Stage/task counts predicted from code are only a starting point.

---

## Step 2 — Driver Failure Modes

**Objective:** separate three different things that all look like "the driver can't take it": a driver OOM, a `maxResultSize` failure, and a broadcast build.

### 2a. Keep results off the driver

```python
n_rows = 20000
df = (
    spark.range(n_rows)
    .select((F.col("id") % 100).cast("string").alias("key"),
            F.lit("x" * 200).alias("payload"))
)

# Small result (100 rows) -> fine to collect
print(len(df.groupBy("key").count().collect()))

# Large-ish result: one big array per key
agg = df.groupBy("key").agg(F.collect_list("payload").alias("payloads"))

# agg.collect()   # ~4 MB to the driver here; at GB scale this is the driver-OOM pattern

# The "noop" format runs the whole computation and DISCARDS the output. It's a
# benchmarking sink, so the driver never holds the data. In a real pipeline you
# would write to Delta or a Volume instead.
agg.write.format("noop").mode("overwrite").save()
```

### 2b. Inspect driver memory settings

```python
conf = sc.getConf()
for k in ["spark.driver.memory", "spark.driver.maxResultSize",
          "spark.driver.cores", "spark.driver.memoryOverhead"]:
    print(f"{k} = {conf.get(k, 'not set explicitly (default / node-type sizing)')}")
```

**What to observe:**
- These are **launch-time** settings. `spark.conf.set()` on a running session won't resize the driver.
- On Databricks, driver sizing mainly comes from the **driver node type**, so several values may show as unset.
- Compare with the **Environment** tab.

### 2c. Optional: trigger a `maxResultSize` failure (scratch cluster only)

1. On a **scratch cluster**, add `spark.driver.maxResultSize 1m` to the cluster's Spark config and restart it.
2. Run `agg.collect()` from Step 2a.
3. **Expected:** the job is aborted with a `SparkException` saying the total size of serialized results is bigger than `spark.driver.maxResultSize` (exact wording varies by version).
4. Remove the setting afterward.

**Exam trap:** this is a **configured guard**, not an out-of-memory error. A real driver OOM shows up as `OutOfMemoryError` / an unresponsive or restarted driver. Raising `maxResultSize` lets *more* data reach the driver, which can make a real OOM **more** likely. The fix is to collect less (aggregate first or write to storage), then size the driver if needed.

### 2d. A broadcast is collected at the driver

```python
small = spark.range(1000).select(F.col("id").cast("string").alias("key"),
                                 (F.col("id") * 10).alias("dim_val"))

df.join(F.broadcast(small), "key").count()
```

**What to observe:** **SQL/DataFrame tab** -> click the query -> find the **BroadcastExchange** node. Its metrics include data size and *time to collect*, then build/broadcast time (names vary by version). The driver first **collects the whole broadcast table into its own heap**, then ships it to executors, which is why a large broadcast side can OOM the driver.

---

## Step 3 — Executor Memory Pressure

**Objective:** see how partition layout and caching affect executor memory.

### 3a. Too few partitions, caused by `coalesce`

```python
df = spark.range(0, 100000, 1, 8).coalesce(2)
print(f"Partitions: {df.rdd.getNumPartitions()}")

df.count()   # run an action, then look at the Stages tab
```

**What to observe:** the stage that generates the data has only **2 tasks**, even though the source had 8 partitions.

**Why:** `coalesce` is narrow, so it merges partitions *inside the same stage*. The **upstream work also shrinks to that parallelism**. In a real job, `spark.read.parquet(...).coalesce(1)` means one task does the whole scan and everything up to the next shuffle.

```python
# Real-world shape (do not run on production data):
# df_big = spark.read.parquet("abfss://<container>@<account>.dfs.core.windows.net/<path>")
# df_big.coalesce(1)...
```

**Exam trap:** a parquet read *by itself* is split by size (see Step 6c), so 2 huge partitions come from a bad `coalesce`/`repartition`, too few shuffle partitions, or non-splittable inputs (e.g. large gzip files). A streaming-style pipeline (scan, filter, write) in a single task is mostly slow; the OOM risk comes from operations that **hold data in memory** in that task (a pandas UDF over the whole partition, a window without `partitionBy`, a huge `collect_list`).

### 3b. Cache behavior

```python
df_cache = spark.range(0, 5_000_000, 1, 8).select("id", (F.col("id") * 2).alias("x"))
df_cache.cache()
df_cache.count()   # materializes the cache
```

**What to observe:** **Storage tab** -> storage level (DataFrame `cache()` defaults to **memory-and-disk**), fraction cached, size in memory and on disk. **Executors tab** -> storage memory used vs total.

**Key point:** storage memory is **evictable**. Too much caching usually shows up as eviction, recomputation, spill to disk, and GC pressure, **not** as a clean OOM. It can contribute to an OOM when execution memory can't reclaim enough space (full memory model on Day 7). On Databricks the separate **disk cache** also speeds up repeated Parquet/Delta reads.

```python
spark.catalog.clearCache()
```

---

## Step 4 — Data Skew

**Objective:** create a hot key, observe the skew signature, and fix it correctly.

### 4a. Create skewed data

```python
n = 1_000_000
df_skewed = (
    spark.range(n)
    .withColumn("key", F.when(F.col("id") % 10 < 9, F.lit("heavy"))
                        .otherwise(F.concat(F.lit("light_"), (F.col("id") % 1000).cast("string"))))
    .withColumn("value", F.col("id"))
)

df_skewed.groupBy("key").count().orderBy(F.desc("count")).show(3)
```

90% of rows share the key `heavy`. Input partitions are evenly sized (they come from `range`), so skew only appears **after a shuffle by key**.

### 4b. See the skew

**(i) A deterministic view of partition sizes**

```python
(df_skewed.repartition(8, "key")
    .withColumn("pid", F.spark_partition_id())
    .groupBy("pid").count()
    .orderBy(F.desc("count"))
    .show())
```

One partition holds about 900,000 rows; the others hold a few thousand or fewer. Hash-partitioning by the hot key puts **all of that key's rows in one partition**, which is why "repartition by the skewed column" makes skew worse, not better.

**(ii) `groupBy().count()` does NOT show much skew**

```python
df_skewed.groupBy("key").count().collect()
```

**What to observe:** in the Stages tab, Stage 0 shuffle-write records are small, and the reducer tasks are balanced. **Partial aggregation** pre-combines `heavy` inside each input partition, so each map task sends about one row for the hot key. Skew hurts mainly with **joins**, window functions, `repartition`/sort by the key, and non-algebraic aggregates such as `collect_list`.

**(iii) A skewed join**

```python
# Disable auto-broadcast so the join is a shuffle (sort-merge) join
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

dim = (
    spark.range(1001)
    .withColumn("key", F.when(F.col("id") == 1000, F.lit("heavy"))
                        .otherwise(F.concat(F.lit("light_"), F.col("id").cast("string"))))
    .withColumn("dim_val", F.col("id") * 10)
    .drop("id")
)

joined = df_skewed.join(dim, "key")
print(joined.count())
joined.explain()   # expect SortMergeJoin with an Exchange on each side
```

**What to observe:** **Stages tab** -> the join's reduce stage -> **Summary Metrics** -> **Shuffle Read Size / Records**.
- The **Max** is about 900,000 records vs a much smaller **Median**.
- One task (holding `heavy`) runs noticeably longer than the rest.

Use *records* and the Max-vs-Median gap as your signature. At toy scale, durations are only seconds.

### 4c. Fix 1: broadcast (best when one side is small)

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", ORIG_CONFS["spark.sql.autoBroadcastJoinThreshold"])
joined_bc = df_skewed.join(F.broadcast(dim), "key")
print(joined_bc.count())
joined_bc.explain()   # BroadcastHashJoin: the large side is not shuffled, so no skewed reducer
```

### 4d. Fix 2: AQE skew-join handling (sort-merge joins only)

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # keep it a sort-merge join

for k in ["spark.sql.adaptive.skewJoin.enabled",
          "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
          "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"]:
    print(k, "=", spark.conf.get(k, "not set"))

df_skewed.join(dim, "key").count()
```

**At this toy scale AQE will probably NOT split anything.** A partition is treated as skewed only if it is larger than `skewedPartitionFactor` × the median **and** larger than `skewedPartitionThresholdInBytes` (256MB by default). To see it act, lower the thresholds (optional experiment):

```python
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64k")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64k")

joined_aqe = df_skewed.join(dim, "key")
joined_aqe.count()
joined_aqe.explain()   # after execution, look for a skewed join/shuffle read (e.g. skew=true); wording varies by version
```

If nothing changes, that is itself the lesson: AQE's defaults target partitions of hundreds of MB.

**Exam trap:** AQE skew handling applies to **joins** (sort-merge). It does not rewrite skewed `groupBy` aggregations.

### 4e. Fix 3: salting a join (when both sides are large and broadcast isn't possible)

```python
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

n_salt = 8

# Big side: add a random salt 0..n_salt-1 to every row
big_salted = df_skewed.withColumn("salt", (F.rand(seed=42) * n_salt).cast("int"))

# Small side: replicate every row once per salt value
salts = spark.range(n_salt).select(F.col("id").cast("int").alias("salt"))
dim_salted = dim.crossJoin(salts)

joined_salted = big_salted.join(dim_salted, ["key", "salt"])

# Sanity check: the salted join must return exactly the same number of rows
plain_count = df_skewed.join(dim, "key").count()
salted_count = joined_salted.count()
print(plain_count, salted_count, plain_count == salted_count)
```

**What to observe:** in the join's reduce stage, the Max **Shuffle Read Records** drops from about 900,000 to roughly 900,000 / 8 (the exact figure depends on how the salted keys hash into partitions).

**Trade-offs:**
- The small side is replicated **n_salt** times, so salting only pays off when that copy is affordable. If the small side fits in memory, broadcast (Fix 1) is simpler.
- Salting needs a sanity check because a wiring mistake silently gives wrong results.
- For algebraic aggregates like `count`/`sum`, partial aggregation already handles hot keys (Step 4b), so manual two-stage salting is rarely needed there.

### 4f. Restore settings

```python
restore_confs()
spark.conf.set("spark.sql.adaptive.enabled", "false")   # keep AQE off until Step 6 finishes
```

---

## Step 5 — Executors, Configuration, and Where Python Runs

### 5a. List executors

```python
# PySpark's public SparkStatusTracker does not expose executor info, so this goes
# through Py4J to the JVM StatusTracker (private-ish access; classic compute only).
infos = sc._jsc.sc().statusTracker().getExecutorInfos()
print(f"Entries (the driver counts as one): {len(infos)}")
for i in infos:
    print(i.host(), i.port(), "running tasks:", i.numRunningTasks())

print("defaultParallelism (roughly total cores):", sc.defaultParallelism)
```

**What to observe:** each entry has a host, port, storage-memory numbers, and running-task count. There is **no executor ID or core count** on this object. For those, use the **Executors tab** in the Spark UI, which lists the driver and every executor with its cores, memory, and heartbeat status. On Databricks, each worker normally runs **one executor using all of its cores**.

### 5b. Inspect configuration

```python
conf = sc.getConf()
for k in ["spark.executor.cores", "spark.executor.memory",
          "spark.executor.heartbeatInterval", "spark.network.timeout",
          "spark.task.maxFailures", "spark.stage.maxConsecutiveAttempts"]:
    print(f"{k} = {conf.get(k, 'not set explicitly (default applies)')}")

# SQL confs are read from the session, not the SparkConf
for k in ["spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
          "spark.sql.files.maxPartitionBytes"]:
    print(f"{k} = {spark.conf.get(k, 'not set')}")
```

**Defaults to compare against:**
- Heartbeat interval **10s**
- `spark.network.timeout` **120s**. An executor is marked **lost** if the driver hears no heartbeat within this window.
- `spark.task.maxFailures` **4**
- `spark.stage.maxConsecutiveAttempts` **4**
- Shuffle partitions **200** (may show `auto` on some Databricks compute)
- `maxPartitionBytes` **128MB**, possibly displayed in bytes such as `134217728b`

Databricks may override some of these, so treat this output as authoritative for your cluster.

### 5c. Where does Python code run?

```python
import os, socket
print("Driver Python process:", socket.gethostname(), os.getpid())

@F.udf("string")
def where_am_i(_):
    import os, socket
    return f"{socket.gethostname()}:{os.getpid()}"

(spark.range(0, 8, 1, 4)
    .select(where_am_i("id").alias("python_worker"))
    .distinct()
    .show(truncate=False))
```

**What to observe:** the process IDs returned by the UDF differ from the driver's. Python UDF code runs in **Python worker processes on the executors**, outside the executor JVM. The driver's Python process talks to the driver JVM through Py4J. DataFrame operations themselves run in the JVM. This is why Python-side memory is governed by container overhead (`memoryOverhead` / `spark.executor.pyspark.memory`) rather than JVM heap.

---

## Step 6 — Partition-to-Task Mapping

### 6a. Task counts across stages (AQE off)

```python
df = spark.range(0, 1000, 1, 8)
print("range partitions:", df.rdd.getNumPartitions())

df2 = df.filter(F.col("id") % 2 == 0)
print("after filter:", df2.rdd.getNumPartitions(), "(unchanged: same stage)")

df3 = df2.groupBy((F.col("id") % 4).alias("bucket")).count()
print("shuffle.partitions =", spark.conf.get("spark.sql.shuffle.partitions"))

df3.collect()

# `n` in spark.range(n) is the ROW count, not the partition count
print(spark.range(1000).rdd.getNumPartitions(), "partitions vs defaultParallelism", sc.defaultParallelism)
```

**What to observe:** Stage 0 has **8 tasks**; Stage 1 has as many tasks as shuffle partitions (200 by default, with AQE off). With AQE on, Stage 1 would typically shrink to a handful of tasks.

### 6b. `repartition` vs `coalesce`

```python
df = spark.range(100).repartition(20)
print("repartition(20):", df.rdd.getNumPartitions())

print("repartition(50):", df.repartition(50).rdd.getNumPartitions(), "(shuffle; can increase)")
print("coalesce(5):    ", df.coalesce(5).rdd.getNumPartitions(), "(no shuffle; can only decrease)")
print("coalesce(100):  ", df.coalesce(100).rdd.getNumPartitions(), "(n > current: no-op, not an error)")
```

Remember from Step 3a that `coalesce` also lowers the parallelism of the stage it joins.

### 6c. File reads are split by size, not one partition per file

```python
# Use a location you can write to, e.g. a Unity Catalog volume
lab_path = "/Volumes/<catalog>/<schema>/<volume>/day4_lab_small_files"

spark.range(0, 2_000_000).repartition(50).write.mode("overwrite").parquet(lab_path)
n_files = len([f for f in dbutils.fs.ls(lab_path) if f.name.endswith(".parquet")])

print("files:", n_files, "-> partitions:", spark.read.parquet(lab_path).rdd.getNumPartitions())

spark.conf.set("spark.sql.files.maxPartitionBytes", "1m")
print("with maxPartitionBytes=1m ->", spark.read.parquet(lab_path).rdd.getNumPartitions())

spark.conf.set("spark.sql.files.maxPartitionBytes", ORIG_CONFS["spark.sql.files.maxPartitionBytes"])
```

**What to observe:** with the default setting, the 50 small files are **packed together** into far fewer partitions (the exact number depends on your core count and file sizes). Shrinking `maxPartitionBytes` gives roughly one partition per file. Large files are **split**, and small files are **combined**, based on `spark.sql.files.maxPartitionBytes` (128MB) and the per-file open cost, not one partition per file.

```python
dbutils.fs.rm(lab_path, True)   # cleanup
```

---

## Step 7 — Cleanup

```python
restore_confs()               # AQE, broadcast threshold, maxPartitionBytes, AQE skew settings
spark.catalog.clearCache()
```

---

## Lab Checklist

- [ ] Observed 1 Job with 2 Stages, and understood why `repartition()` adds a third
- [ ] Read the plan bottom to top and matched the Exchange to the stage boundary
- [ ] Ran multiple actions and confirmed separate Jobs; saw the sort sampling job
- [ ] Saw how AQE changes task counts and job entries
- [ ] Kept results off the driver (`noop` sink) and inspected driver memory settings
- [ ] Understood `maxResultSize` failure vs real driver OOM (optionally reproduced it on a scratch cluster)
- [ ] Saw the BroadcastExchange collect time and connected it to driver memory
- [ ] Saw that `coalesce` shrinks upstream parallelism and why that causes huge partitions
- [ ] Observed cache behavior in the Storage tab (memory-and-disk, evictable)
- [ ] Showed skew via partition sizes and Max-vs-Median shuffle read records on a join
- [ ] Explained why `groupBy().count()` masks skew (partial aggregation)
- [ ] Applied broadcast, AQE skew-join, and salted-join fixes, and verified salted row counts
- [ ] Listed executors via Py4J and compared config defaults (heartbeat 10s, network timeout 120s)
- [ ] Confirmed Python UDFs run in separate Python worker processes
- [ ] Verified `range(n)` partitions, file-read partitioning, and `repartition`/`coalesce` behavior

---

## Cross-References

- **Day 3:** the salted-*join* pattern used in Step 4e.
- **Day 4 notes:** Parts 1-6, whose claims this lab exercises (driver/executor roles, `maxResultSize` vs OOM, heartbeat vs `spark.network.timeout`, partition counts, skew fixes).
- **Day 5:** DAG formation, lazy evaluation, and physical plan construction
- **Day 6:** what exactly happens during the shuffle between Stages
- **Day 7:** executor memory regions, GC, and spill behavior
- **Day 8:** using the Spark UI to identify skew, slow tasks, and memory pressure visually
