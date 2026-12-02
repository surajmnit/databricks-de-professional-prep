# Day 8 — Spark UI and Query Profile: Diagnosing Bottlenecks

## Exam Objectives

Maps to **Section 6: Cost & Performance Optimization**:
- "Use the query profile to analyze the query and identify bottlenecks, such as bad data skipping, inefficient types of joins, and data shuffling."

Also underpins the "Query Profiler UI and Spark UI" bullet in **Section 5** (Day 21 covers that bullet's system-tables/observability angle; this day owns the actual *tool navigation and diagnostic skill*).

*(The objective wording matches the published exam guide. Section weights and the guide's revision date are not verified here, so check the current official guide.)*

*(This day assumes Day 4's Driver/Executor/Stage model, Day 5's DAG/physical-plan reading, Day 6's shuffle mechanics, and Day 7's memory/spill model. We apply them inside the actual UI rather than re-deriving them.)*

---

## Part 1 — Spark UI: A Systematic Investigation Workflow

Symptoms overlap in the Spark UI: a long-running stage with spill and a few slow tasks could be data skew, insufficient executor memory, too few partitions, **or** an inefficient join strategy. Guessing wastes time. A fixed sequence helps:

### Step 1: Stages tab, sorted by Duration (descending)
Click into the single longest stage. Most jobs have one dominant bottleneck stage.

### Step 2: Pull the key numbers from that stage's Summary Metrics
- **Median vs. Max task duration**
- **Median vs. Max Shuffle Read Size / Records** per task
- **Spill (Memory) / Spill (Disk)** and **GC time**
- **Number of tasks**

### Step 3: Ask three diagnostic questions

These thresholds are **rules of thumb**, not exam-defined constants.

| Question | If yes -> | Fix (cross-reference) |
|---|---|---|
| Is Max duration far above the Median (e.g. >5x), **and** is shuffle read also lopsided? | **Data skew** | Broadcast the small side if it fits; otherwise check whether AQE skew-join applies (**joins only**, thresholds in Part 3) or salt the key (Day 6). Skew in a plain `groupBy().count()` is usually masked by partial aggregation (Day 4/6). |
| Does spill appear on many tasks, or is GC time above ~10% of task time (Executors tab)? | **Memory pressure** | Get more partitions/smaller partitions or more memory per task (Day 7). With AQE on, raising `spark.sql.shuffle.partitions` may be coalesced back down. Also consider `advisoryPartitionSizeInBytes`. On a SQL warehouse, reduce rows/columns or increase warehouse size. |
| Is task count below ~2-4x the total cores, with tasks running long? | **Underparallelism** | For shuffle stages, raise the partition count; for the scan stage, adjust file/partition sizing (`maxPartitionBytes`) or `repartition()` (Day 4/6). If AQE coalesced partitions on purpose, low counts on small data are fine. |

Also rule out: one slow task with **balanced** shuffle read (a straggler: slow node, GC, or disk), which is not skew.

### Step 4: If none of those fit, open the SQL/DataFrame tab
Check the physical plan for cross joins, missing predicate pushdown, or a `SortMergeJoin` where a `BroadcastHashJoin` would work instead (Day 5/6). On Photon, operator names differ (e.g. Photon-prefixed operators).

### Step 5: Validate the fix against the metric, not wall-clock time alone
Confirm the underlying number moved: GC time back **below ~10%**, spill gone or much reduced, Max/Median ratio near 1-2x, bytes scanned down. Wall-clock time can improve for unrelated reasons (cluster warm-up, cached data) and hide a fix that didn't work.

**Suggested triage order:** skew first (a hot partition can itself cause spill and GC on that one task), then memory pressure, then underparallelism. Treat this as a sensible workflow. The exam tests whether you can map symptoms to causes and fixes, and it doesn't mandate a diagnosis order.

---

## Part 2 — Spark UI Tabs Reference

| Tab | What it's for | Key signal to check |
|---|---|---|
| **Jobs** | One row per **Job** (an action produces at least one; sorts and `take()` can add more, Day 4/5) | Which Job took longest; failed jobs |
| **Stages** | One row per shuffle-bounded stage | Duration, Shuffle Read/Write, **Spill (Memory/Disk)**, task Summary Metrics. The primary bottleneck-hunting tab |
| **Storage** | Cached RDDs/DataFrames | Whether a cache fit in memory or went to disk, fraction cached (Day 7) |
| **Environment** | Spark configuration properties for the application | Launch-time settings. **Session-level changes made with `spark.conf.set()` may not appear here**, so verify those with `spark.conf.get()` |
| **Executors** | Per-executor resource usage | Task time / **GC time** (highlighted when high), storage memory, shuffle read/write per executor: reveals *which* executor is struggling |
| **SQL / DataFrame** | The physical query plan and per-operator metrics (Day 5) | `Exchange` = shuffle, `BroadcastExchange` = broadcast, `SortMergeJoin` vs broadcast join |

---

## Part 3 — Adaptive Query Execution (AQE): What It Changes at Runtime

AQE re-optimizes the **physical plan during execution**, using real statistics gathered after each completed shuffle (query) stage, not just the estimates Catalyst starts with. It is **enabled by default** (`spark.sql.adaptive.enabled = true`). (It does not apply to Structured Streaming queries.)

| AQE Feature | Config | What it does |
|---|---|---|
| **Coalesce shuffle partitions** | `spark.sql.adaptive.coalescePartitions.enabled` (default `true`) | After a shuffle, merges adjacent **small** partitions into fewer, right-sized ones. It addresses *too many tiny partitions* (over-parallelism), and only merges **down** from the configured count. |
| **Skew join optimization** | `spark.sql.adaptive.skewJoin.enabled` (default `true`) | For **sort-merge joins**, splits a partition that is much larger than the median into sub-partitions processed in parallel. A partition counts as skewed only if it exceeds `skewedPartitionFactor` (5x median) **and** `skewedPartitionThresholdInBytes` (256 MB). It does **not** rewrite skewed aggregations. |
| **Dynamic join strategy switching** | Part of AQE's runtime re-planning (runtime broadcast threshold config on top of `spark.sql.autoBroadcastJoinThreshold`; Databricks may use its own value) | If actual post-shuffle sizes show one side is small enough, AQE can **convert a sort-merge join into a broadcast join** even though the original plan chose sort-merge. The shuffle map stages have already run by then, so a broadcast planned up front (or hinted) still saves more. |

**Related but different:** Databricks can also choose a broadcast join from **history** (measurements from earlier runs of similar queries). Query Profile labels this with the applied-acceleration insight `HISTORY_BASED_JOIN_STRATEGY`. That is not the same mechanism as AQE's runtime conversion.

**Exam trap:** AQE skew handling and manual salting (Day 6) are **two tools for the same problem in joins**. A scenario stressing "minimal code changes" or "without modifying the query" points to **AQE skew join** (on by default). A scenario where AQE is disabled, where the skew is in an aggregation, or where the skew is too small/extreme for AQE's thresholds points to **manual salting** (or broadcast).

**Exam trap:** AQE decisions are made **per completed shuffle stage**, not for the whole query upfront. That is why it can catch cases where the *initial* estimate was wrong (e.g. a heavily filtered table turns out much smaller than its unfiltered statistics suggested).

---

## Part 4 — Query Profile (Databricks SQL and serverless compute)

Query Profile is Databricks' operator-level view of a query's execution, with more automated insight surfacing than the raw Spark UI.

### Where it is available
- **SQL warehouses** (via Query History or the SQL editor)
- **Notebooks attached to a SQL warehouse or serverless compute** (via the link/"See performance" under the cell)
- **Lakeflow pipelines UI** (Query History tab) and **jobs** run on SQL warehouses or serverless compute
- For Databricks SQL queries you can also **open the profile in the Spark UI** (kebab menu)

A profile is **not available for queries answered from the query cache** (change the query trivially, e.g. the `LIMIT`, to bypass the cache).

For **classic all-purpose/job clusters**, use the **Spark UI**.

### Access requirements
To view a query profile you must be **the query's owner** or have **at least `CAN MONITOR`** on the SQL warehouse that executed it. This is a compute/workspace-level permission, distinct from Unity Catalog data grants (Day 18). To share a profile: share the URL with someone who has `CAN MANAGE` on the query, or download it as **JSON** and have them import it (imports aren't persisted).

### Navigating the profile
- **Query details panel:** status, compute, statement, key metrics (filter icons show % of data pruned during scanning), wall-clock breakdown (scheduling, optimization/file pruning, execution), aggregated task time, I/O, and a summary of top insights
- **Top operators:** the most expensive operators
- **DAG graph:** operators with metrics such as **Time spent**, **Memory peak**, **Rows**. Click an operator for detail
- **Performance insights tab:** full detail for each insight
- By default, metrics for some low-impact operators are hidden. Use the kebab menu -> **Enable verbose mode** to see all operators and extra metrics

### Common operators
| Operator | Meaning |
|---|---|
| **Scan** | Data read from a data source and output as rows. Data-skipping/pruning metrics live here |
| **Join** | Rows from multiple relations combined |
| **Union** | Rows from same-schema relations concatenated |
| **Shuffle** | Data redistributed across the cluster; expensive because it moves data between executors (same concept as `Exchange`) |
| **Hash / Sort** | Rows grouped by key and aggregated (`SUM`, `COUNT`, `MAX`, ...) |
| **Filter** | Rows filtered by a condition (e.g. `WHERE`) |

### Reading the three bottleneck categories from the exam objective

| Exam category | Where you see it |
|---|---|
| **Bad data skipping** | Scan metrics show little pruning (files/bytes read vs. pruned; the pruning filter icon in the summary). Insights that point here: `COVERAGE_STATS_DELTA` (data-skipping stats missing/incomplete), `COVERAGE_FILTER_KEYS_CLUSTERING` / `COVERAGE_FILTER_KEYS_PARTITIONING` (filters don't use the clustering/partition keys), `DATA_FILE_SIZE` (many small files), `WIDE_PROJECTION` (reading all columns). Storage-layer fixes are Day 9-11 |
| **Inefficient join** | Inspect the **Join** operator for the join type/strategy (broadcast vs shuffled, nested-loop/cross join). Join-related insights: `EXPLODING_JOIN` (far more rows out than in), `SELECTIVE_JOIN` (far fewer rows out: filter earlier), `REDUNDANT_JOIN`, and `COVERAGE_STATS_OPTIMIZER` (missing optimizer statistics lead to heuristic plans). There is **no insight named for "sort-merge where broadcast would do"**, so you spot that in the operator details |
| **Data shuffling** | **Shuffle** operators dominating time/rows in the DAG and Top operators; related insights `DATA_SKEW` (recommends key salting or pre-aggregation) and `DATA_SPILL` (recommends a larger warehouse or fewer rows/columns) |

### Other insights worth recognizing
`COVERAGE_PHOTON` (operation not Photon-accelerated), `REDUNDANT_AGGREGATION`, `EXCESSIVE_QUEUE_TIME` (add warehouse clusters), `IO_THROTTLING`, `CONCURRENT_WRITE`, `MANUAL_DATA_LAYOUT` (consider automatic liquid clustering). **Applied accelerations** (no action needed) include `AUTO_LIQUID_CLUSTERING`, `HISTORY_BASED_JOIN_STRATEGY`, and `SHORT_QUERY_PRIORITIZATION`.

**Exam trap:** a scenario naming the compute helps choose the tool: **SQL warehouse or serverless** -> Query Profile (and Query History); **classic cluster** -> Spark UI.

---

## Part 5 — Exam Traps Recap

1. Map symptoms to causes and fixes: skew (task + shuffle-read imbalance), memory pressure (spill/GC), underparallelism (task count vs. cores). A workable triage order is skew first, but the order isn't itself an exam rule.
2. **AQE is on by default.** Its skew handling applies to **joins**, and its coalescing merges small partitions. Manual salting/broadcast is the fallback for aggregations, AQE-disabled cases, or skew AQE's thresholds miss.
3. AQE can **convert a SortMergeJoin to a broadcast join at runtime** from actual shuffle statistics. Databricks can also pick a broadcast from **query history** (`HISTORY_BASED_JOIN_STRATEGY`), which is a separate mechanism.
4. Query Profile needs **ownership or at least `CAN MONITOR`** on the warehouse, which is a compute permission distinct from Unity Catalog grants (Day 18).
5. Query Profile applies to **SQL warehouses and serverless compute**; the Spark UI covers **classic clusters** (and DBSQL queries can also be opened in the Spark UI).
6. "Bad data skipping" shows up as poor pruning on the **Scan** operator and in insights such as `COVERAGE_STATS_DELTA` and `COVERAGE_FILTER_KEYS_*`. The fixes (statistics, clustering, partitioning, file compaction) are Day 9-11 material.
7. **Verbose mode** reveals hidden operators and extra metrics.
8. Queries served from the **query cache** have no profile.
9. Validate a fix against the **metric that was wrong** (GC %, skew ratio, spill, bytes scanned), not wall-clock time alone.

---

## Cross-References
- Day 4: Driver/Executor/Stage/Task model underlying everything the Spark UI displays.
- Day 5: Physical plan reading: `Exchange`, `BroadcastExchange`, `SortMergeJoin`, whole-stage codegen.
- Day 6: Shuffle mechanics and the salted-join fix. Compare with AQE's automatic skew-join handling here.
- Day 7: Memory regions, spill, and GC, the metrics behind the "memory pressure" branch.
- Day 9-11: Data skipping, statistics, clustering, and partitioning: the storage-layer fixes for the "bad data skipping" symptom this day teaches you to detect.
- Day 18: `CAN MONITOR` warehouse permission vs. Unity Catalog data grants.
- Day 21: System-tables/observability framing of query history (`system.query.history`, `statement_id` join key) for building dashboards on top of what this day covers manually.
