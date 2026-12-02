# Day 7 — Spark Memory, Garbage Collection, and OOM

## Exam Objectives

This day covers **Section 6: Cost & Performance Optimization** of the Databricks Data Engineer Professional exam: where memory goes, why OOMs happen, and how to prevent them. (Check the official exam guide for current section names and weights.)

Memory questions appear in:
- Troubleshooting questions (driver vs executor OOM, heap vs container kills)
- Configuration questions (which property to change, and whether it can be changed at runtime)
- Performance questions (is this slow because of spill/GC?)
- Caching questions (what happens when I cache this?)

---

## Part 1 — Executor Memory Regions

### The Complete Picture

An executor's memory has two parts: the **JVM heap** and memory **outside the heap** (overhead). The container/node must hold both.

```
Executor container
├─ JVM heap (spark.executor.memory)
│   ├─ Reserved memory: 300 MB (fixed)
│   └─ Usable heap = heap - 300 MB
│       ├─ Spark memory = spark.memory.fraction (0.6) x usable heap
│       │   ├─ Storage region  (protected share = spark.memory.storageFraction, 0.5 of Spark memory)
│       │   └─ Execution region (the rest)          <- the boundary is SOFT (see Part 2)
│       └─ User memory = remaining 0.4 x usable heap
│
└─ Outside the heap (spark.executor.memoryOverhead)
    ├─ JVM overhead: thread stacks, metaspace, direct/native buffers
    ├─ Python worker processes (Python UDFs etc.), unless spark.executor.pyspark.memory is set separately
    └─ Other native allocations
    (+ spark.memory.offHeap.size, if Spark's own off-heap memory is enabled)
```

Worked example, 10 GB heap: about 300 MB reserved; ~9.7 GB usable; Spark memory ~ 0.6 x 9.7 = ~5.8 GB (storage-protected share ~2.9 GB); user memory ~ 0.4 x 9.7 = ~3.9 GB.

### Execution Memory

Used for:
- **Shuffle sort buffers** and sort-based operations
- **Hash tables** for hash joins and hash aggregation
- **Aggregation buffers** holding intermediate results

**When it can't get more memory:** the task **spills** to local disk (sort/aggregation/join data), then merges later. If it cannot even get its minimum, you get an OOM.

### Storage Memory

Used for:
- **Cached DataFrames/RDDs** (per storage level)
- **Broadcast variable blocks** held in the executor's block manager

**When it's full:** new cache blocks evict older cached blocks (LRU). Whether a block that doesn't fit is dropped or written to disk depends on the storage level (`MEMORY_ONLY` blocks are simply not kept and get recomputed; `MEMORY_AND_DISK` blocks go to disk).

### User Memory

Used for:
- Your own data structures in JVM (Scala/Java) code
- Internal metadata and objects created by user-defined JVM code

Spark does **not** manage this region: exhausting it means a plain JVM **OOM (Java heap space)**.

(Python UDF worker processes are **not** in user memory. They live outside the JVM, see Part 3.)

### Reserved (System) Memory

A fixed **300 MB** of the heap set aside for Spark's internal objects. It is **not** a percentage of the heap, and it isn't where JVM native/direct memory lives. That comes from **overhead**, outside the heap.

### Overhead (Off-Heap) Memory

`spark.executor.memoryOverhead` covers JVM overhead, direct byte buffers, thread stacks, native libraries, and (unless `spark.executor.pyspark.memory` is set) Python workers. Running out here doesn't produce a Java heap error. Instead the **container is killed** for exceeding its memory limit.

---

## Part 2 — Unified Memory Model (Spark 1.6+)

### The Key Change

Before Spark 1.6 (legacy mode), execution and storage were **hard-partitioned** (e.g. `spark.shuffle.memoryFraction` and `spark.storage.memoryFraction`). Free space in one couldn't help the other. That legacy mode was removed in Spark 3.0.

Spark 1.6+ uses a **unified** pool shared by execution and storage:

```
Execution + Storage = spark.memory.fraction x (heap - 300 MB)
```

### The Eviction Rules (Soft Boundary)

Either side can **borrow** unused memory from the other, but the rules are asymmetric:

| Situation | What happens |
|---|---|
| Execution needs memory and the pool has free space | Takes it, including space storage isn't using |
| Execution needs more, and storage holds cached blocks **beyond** its protected region | **Execution can evict** those cached blocks (LRU) |
| Cached blocks **within** the protected region (`storageFraction` x Spark memory) | **Not evictable by execution** |
| Storage needs memory | Uses free space, including space borrowed from idle execution; it **cannot evict execution memory in use** |
| Execution still can't get memory | **Spill to disk**; OOM if even the minimum can't be met |

Two consequences:
- Cached data can be evicted by shuffles/aggregations (unless it sits within the protected region), and it must then be **recomputed or re-read**.
- Execution memory in use is never taken away, because taking it back would be too complex. Heavy caching therefore doesn't directly starve an already-running task, but a large cache **within the protected region** does reduce what execution can get.

### Per-Task Share

Execution memory is shared among the tasks **running concurrently** in an executor: each gets roughly between 1/(2N) and 1/N of the execution pool (N = active tasks). **More cores per executor means less memory per task**, a common lever for spill/OOM (larger or fewer-core nodes).

---

## Part 3 — Python UDF Memory

### Where Python Code Runs

Python UDFs run in **separate Python worker processes** on each executor node, not inside the JVM:

```
Executor JVM (heap: spark.executor.memory)
└─ Spark tasks, Spark memory regions, JVM GC

Python worker process(es)  <- outside the heap
└─ Python UDF execution, Python heap, Python GC
```

Their memory comes out of the container's **overhead** (`spark.executor.memoryOverhead`), unless `spark.executor.pyspark.memory` is set, which gives PySpark its own explicit allowance.

### Python UDFs vs Pandas UDFs

| | Regular Python UDF | Pandas (vectorized) UDF |
|---|---|---|
| Runs in | Python worker process | **Python worker process** |
| Data transfer | Row-at-a-time, pickled | **Arrow batches** (`spark.sql.execution.arrow.maxRecordsPerBatch`, default 10,000 rows) |
| Overhead | High per-row serialization | Much lower per-row overhead |

```python
import pandas as pd
from pyspark.sql.functions import udf, pandas_udf
from pyspark.sql.types import IntegerType

@udf(IntegerType())               # Python worker, row at a time
def add_one(x):
    return x + 1

@pandas_udf(IntegerType())        # Python worker, batch at a time via Arrow
def add_one_batch(s: pd.Series) -> pd.Series:
    return s + 1
```

**Important:** Pandas UDFs are faster because of vectorization and Arrow transfer, **not** because they avoid the Python process or use JVM memory. They still run in Python, and Arrow transfer is not always zero-copy. Grouped/`applyInPandas` UDFs load a **whole group** into memory, so one huge group can exhaust memory.

### When Python Memory Runs Out

Symptoms:
- The executor's **container is killed** (e.g. "container killed for exceeding memory limits" on YARN/Kubernetes) or the task fails with "Python worker exited unexpectedly"
- The **JVM heap looks fine** and there is no `Java heap space` error, because the memory that ran out is outside the heap

Fixes:
- Prefer **built-in functions** over UDFs where possible
- Use Pandas UDFs and keep batches/groups small (`arrow.maxRecordsPerBatch`, avoid giant groups)
- **More partitions** so each task handles less data
- Increase **`spark.executor.memoryOverhead`** and/or set **`spark.executor.pyspark.memory`** (launch-time cluster settings)
- More memory per task: larger/memory-optimized nodes. On Databricks, executor layout is determined by node type.

### `spark.python.worker.memory`

| Property | Default | Meaning |
|---|---|---|
| spark.python.worker.memory | 512m | Memory each Python worker may use **during aggregation** before it **spills to disk**. It's a **spill threshold, not a memory cap**. |
| spark.python.worker.reuse | true | Reuse Python workers across tasks |

Raising `spark.python.worker.memory` does **not** add memory and can make a Python-side OOM/container kill **more** likely.

---

## Part 4 — Driver vs Executor OOM

### Driver OOM

| Cause | Scenario | Fix |
|---|---|---|
| Large `collect()`/`toPandas()` | `df.collect()` on a huge DataFrame | Write to storage; aggregate/filter before collecting |
| Broadcasting a large table | `broadcast(large_df)`: the driver **collects** the whole table first | Avoid large broadcasts (hard cap ~8 GB; far less is safe) |
| Large aggregated result | `df.groupBy("key").agg(collect_list("text")).collect()` | Write instead of collecting |
| High-cardinality result | `df.groupBy("high_card_col").count().collect()` | Don't collect it |

**`maxResultSize` is a different failure.** Exceeding `spark.driver.maxResultSize` aborts the job with an explicit `SparkException` about the total size of serialized results. It is a configured guard, not an OOM. Raising it lets **more** data reach the driver and can make a real OOM **more** likely. The fix for both is to collect less.

**Driver OOM signatures** (vary by platform): `java.lang.OutOfMemoryError` in the driver log, the driver becoming unresponsive under GC pressure, or the driver stopping/restarting (on Databricks, messages such as the driver being unresponsive "likely due to GC").

### Executor OOM

| Cause | Scenario | Fix |
|---|---|---|
| Partition too large | `df.coalesce(2)` on 100 GB gives ~50 GB per partition | Increase partitions; `repartition()`; avoid over-aggressive `coalesce` |
| Skew | One hot key dominates a join/window | Broadcast, AQE skew-join, salting (Day 6) |
| Memory-hungry operation | Huge `collect_list` groups, windows without `partitionBy`, giant explodes | Restructure; more partitions; more memory per task |
| Too few shuffle partitions | `spark.sql.shuffle.partitions = 10` on 50 GB | Increase (or let AQE coalesce from a higher starting count) |
| Off-heap/Python memory | Python UDFs on lots of data | See Part 3 (container kill, not a heap error) |
| Cache pressure | Many large cached DataFrames | Unpersist; note DataFrame `cache()` already spills to disk, so this usually causes eviction/recompute/GC more than a clean OOM |

**Executor OOM signatures:**
- **Heap OOM:** task failure ("Lost task ... in stage ...") with `java.lang.OutOfMemoryError: Java heap space`
- **Container/overhead kill:** `ExecutorLostFailure` / "container killed for exceeding memory limits" with **no** heap error

### The Decision Tree for OOM Diagnosis

```
Failure occurs:
  |
  |- Who failed?
  |   |- Driver
  |   |   |- SparkException about maxResultSize -> collect less (config guard, not OOM)
  |   |   `- OutOfMemoryError / unresponsive driver -> collect(), toPandas(), large broadcast
  |   |       Fix: write to storage, aggregate first, avoid large broadcasts, then size the driver
  |   |
  |   `- Executor
  |       |- "Java heap space"?
  |       |   |- One task/executor far heavier than the rest -> skew
  |       |   |     Fix: broadcast, AQE skew join (joins only), salting
  |       |   `- Everything heavy -> partitions too large or memory-hungry operation
  |       |         Fix: more partitions, filter/select earlier, more memory per task
  |       |
  |       `- Container killed / Python worker crashed, heap looks fine?
  |             -> off-heap/Python memory: overhead, pyspark.memory, smaller batches/groups, fewer UDFs
  |
  `- What operation was running?
      |- Shuffle (groupBy, join, sort) -> partition sizing, skew, spill
      |- Python UDF -> container/overhead memory
      `- collect() / broadcast -> driver
```

---

## Part 5 — Garbage Collection

### GC Pressure

Spark on the JVM allocates many short-lived objects (row objects, intermediate aggregation state, deserialized data). When GC runs frequently or for long, task threads pause, so **GC pause = latency**.

Python UDFs add JVM-side serialization objects **and** Python's own memory use, and Python's GC is separate from the JVM's.

### Types of GC

| GC Type | Trigger | Impact |
|---|---|---|
| Minor GC | Young generation fills | Short pause |
| Major/Full GC | Old generation fills | Long pause |
| G1 GC | Default collector since Java 9; region-based | Aims for target pause times |

(The GC in use depends on your Java version and runtime configuration.)

### Reducing GC Pressure

| Technique | How it helps |
|---|---|
| Use built-in DataFrame functions | Tungsten/whole-stage codegen work on compact binary rows with fewer JVM objects |
| Avoid row-at-a-time Python UDFs and RDD-style code | Fewer per-row objects and serialization |
| Use Pandas UDFs where a UDF is needed | Batch (vectorized) processing creates far fewer per-row objects |
| Right-size partitions | Smaller working sets per task |
| Choose the cache level deliberately | `MEMORY_AND_DISK` avoids recompute; serialized levels (Scala/Java) keep fewer live objects |
| Give tasks more memory (fewer concurrent tasks per executor) | Less allocation pressure per task |

### Spark UI GC Metrics

- **Executors tab:** **GC Time** per executor. The UI highlights it when GC time exceeds about **10% of task time**.
- **Stage/task details:** GC time per task, useful for spotting a single task under GC pressure (e.g. a skewed partition).

High GC time points at memory pressure. Check cache volume, skewed partitions, Python UDF usage, and object-heavy operations.

---

## Part 6 — Caching and Persistence

### Cache Levels

```python
from pyspark import StorageLevel

# DataFrame.cache() defaults to MEMORY_AND_DISK (deserialized): memory first, spill to disk
# RDD.cache() defaults to MEMORY_ONLY
df.cache()

df.persist(StorageLevel.MEMORY_ONLY)             # memory only; recompute if evicted or not kept
df.persist(StorageLevel.MEMORY_AND_DISK)         # memory, then disk
df.persist(StorageLevel.DISK_ONLY)               # disk only
df.persist(StorageLevel.MEMORY_AND_DISK_DESER)   # explicit deserialized memory + disk (newer PySpark)

df.unpersist()
spark.catalog.clearCache()   # clear all cached data
```

**PySpark note:** `MEMORY_ONLY_SER` and `MEMORY_AND_DISK_SER` exist in **Scala/Java**, but **not** as PySpark constants. Referencing them from PySpark raises an `AttributeError`.

### Memory Usage of Cached Data

| Storage Level | Memory | CPU | Disk |
|---|---|---|---|
| MEMORY_ONLY | Highest (kept in memory) | Lowest | None |
| MEMORY_AND_DISK | Same, up to available memory | Low | Overflow spills to disk |
| DISK_ONLY | None | Low-moderate | Full data |
| *_SER levels (Scala/Java) | Lower (serialized bytes) | Higher (deserialize on read) | Depends on level |

DataFrame caches are stored as **compressed columnar batches**, so their in-memory size is often much smaller than the raw object size.

### Cache and the Unified Pool

Cached data uses **storage memory** in the unified pool (Part 2):
- `cache()` is **lazy**: nothing is stored until an action runs
- If blocks don't fit, they are dropped and recomputed (`MEMORY_ONLY`) or written to disk (`MEMORY_AND_DISK`); older blocks may be evicted to make room
- Blocks outside the protected storage region can be evicted by execution memory demands

**Best practice:** only cache DataFrames that are reused, and unpersist when done. On Databricks, the separate **disk cache** already speeds up repeated reads of Parquet/Delta files, so Spark caching isn't always needed.

### Cache Size in the Spark UI

**Storage tab:**
- **Storage Level** (e.g. Disk Memory Deserialized)
- **Cached Partitions** and **Fraction Cached**
- **Size in Memory** and **Size on Disk**

---

## Part 7 — Key Config Properties

| Property | Default | Meaning |
|---|---|---|
| spark.executor.memory | Cluster/node config | Executor JVM heap |
| spark.executor.memoryOverhead | max(10% of executor memory, 384 MB) | Off-heap: JVM overhead, native/direct buffers, Python workers. Overhead factor differs for non-JVM (PySpark) apps on some platforms. |
| spark.executor.pyspark.memory | Not set | Explicit memory allowance for PySpark workers (added to the container size) |
| spark.memory.fraction | 0.6 | Fraction of (heap - 300 MB) for Spark memory (execution + storage) |
| spark.memory.storageFraction | 0.5 | Portion of Spark memory protected for storage (evictable only above it) |
| spark.memory.offHeap.enabled / .size | false / 0 | Spark's own off-heap memory for execution/storage (Tungsten), in addition to heap |
| spark.driver.memory | Cluster/node config | Driver JVM heap |
| spark.driver.memoryOverhead | max(10% of driver memory, 384 MB) | Driver off-heap memory |
| spark.driver.maxResultSize | 1g in OSS (Databricks may differ) | Cap on total serialized results returned to the driver; exceeding it aborts the job |
| spark.python.worker.memory | 512m | Python aggregation **spill threshold**, not a cap |
| spark.python.worker.reuse | true | Reuse Python workers across tasks |
| spark.storage.memoryFraction / spark.shuffle.memoryFraction | Legacy | Only for the pre-1.6 legacy memory manager, removed in Spark 3.0 |

There is no `spark.executor.overhead` property. The correct name is `spark.executor.memoryOverhead`.

### Off-Heap Memory (Two Different Things)

1. **`spark.executor.memoryOverhead`:** the container's non-heap allowance (JVM native memory, direct buffers, Python workers). Increase it when the container is killed for exceeding memory limits with no heap OOM.
2. **`spark.memory.offHeap.*`:** Spark itself storing execution/storage data off-heap. It is opt-in and counted in addition to the heap.

### Launch-Time vs Runtime

Memory properties (`spark.executor.memory`, `spark.driver.memory`, `memoryOverhead`, `pyspark.memory`, `spark.driver.maxResultSize`, `spark.memory.fraction`, `spark.python.worker.memory`, ...) are **launch-time** settings. Set them in the cluster's Spark config, not with `spark.conf.set()` in a notebook. Depending on version, `spark.conf.set()` on them either raises a "cannot modify" error or has no effect. On Databricks, executor/driver memory is mainly determined by the **node type**.

---

## Part 8 — Production Memory Checklist

```python
# --- Runtime-settable SQL configs (safe to set in a notebook) ---
spark.conf.set("spark.sql.shuffle.partitions", "400")        # size to shuffle data volume (Day 6)
spark.conf.set("spark.sql.adaptive.enabled", "true")         # confirm AQE is on
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")            # joins only
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# --- Launch-time settings (set in the cluster Spark config / node type) ---
# spark.executor.memory                 -> via node type on Databricks
# spark.executor.memoryOverhead         -> raise for container kills / heavy Python or native use
# spark.executor.pyspark.memory         -> explicit PySpark allowance
# spark.driver.maxResultSize            -> raise only if a bounded collect() genuinely needs it
# spark.memory.fraction                 -> leave at 0.6 unless you have a measured reason
```

Pre-flight pass for a memory-sensitive job:
1. Shuffle partition count matches shuffle data volume (128-256 MB per partition, Day 6), and AQE is on
2. No unbounded `collect()`/`toPandas()`, and no large broadcasts
3. Python UDFs replaced by built-ins or Pandas UDFs where possible. If Python memory is the problem, use overhead/`pyspark.memory`, not `spark.python.worker.memory`
4. Skew checked (Max vs Median task metrics)
5. Cache only what is reused, and unpersist afterward
6. Spill and GC time reviewed in the Spark UI before and after changes

---

## Cross-References

- **Day 4:** Driver and executor roles; `maxResultSize` vs OOM; broadcast collected at the driver
- **Day 6:** Shuffle spill happens when execution memory is insufficient for sort/aggregation; skew fixes
- **Day 8:** Spark UI shows spill, GC time, and cache metrics
- **Day 3:** Python UDF vs Pandas UDF behavior
- **Day 2:** Cluster-level library installation. (I couldn't verify the earlier claim that notebook-scoped installs don't reach UDFs. Check that note against the Databricks docs.)
