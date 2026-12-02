# Day 5 — Spark Execution: DAG, Lazy Evaluation, Transformations, and Physical Plans

## Exam Objectives

This day covers **Section 6: Cost & Performance Optimization** of the Databricks Data Engineer Professional exam: how Spark executes queries, where time is spent, and why some operations are expensive. (Check the official exam guide for current section names and weights, since they get revised.)

Key concepts: lazy evaluation, plan and DAG formation, action vs transformation, narrow vs wide, physical plan reading.

---

## Part 1 — Lazy Evaluation

### What It Means

Spark transformations are **lazy**: they are recorded as a plan but not executed until an **action** is called.

```python
# No execution yet: just building the plan
df = spark.read.parquet("/data/")
df2 = df.filter(F.col("status") == "active")
df3 = df2.groupBy("region").count()      # groupBy().count() is a TRANSFORMATION

# NOW execution happens: the action triggers the whole plan
result = df3.collect()
```

**Note:** `GroupedData.count()` (after `groupBy`) returns a DataFrame, so it is a transformation. `DataFrame.count()` (no groupBy) returns a number, so it is an action.

**Nuance:** reading is not always fully lazy. Schema inference (`inferSchema` on CSV/JSON), file listing, and Delta snapshot loading can launch small jobs before your first real action.

### Why Lazy Evaluation Exists

1. **Optimization opportunity:** Spark sees the whole transformation chain before running anything, so Catalyst can optimize the entire plan.
2. **Less data read and moved:** column pruning, predicate/filter pushdown, and partition pruning reduce what is read and shuffled.
3. **Efficient execution planning:** Spark can pipeline narrow operations into a single stage.

(Lineage-based fault tolerance, recomputing a lost partition from its source, comes from Spark's RDD lineage model rather than from laziness itself.)

### Catalyst Optimizer

Catalyst is Spark SQL's query planning engine. A query passes through these phases:

```
SQL / DataFrame code
    |
Parsing            -> unresolved logical plan
    |
Analysis           -> resolved logical plan (tables/columns resolved via the catalog)
    |
Logical optimization  -> optimized logical plan (rule-based)
    |
Physical planning  -> one or more physical plans, chosen by planner strategies
    |
Code generation / execution on executors
```

**Key optimizations Catalyst applies:**
- Filter/predicate pushdown (filters move toward, or into, the data source)
- Column pruning (only needed columns are read)
- Constant folding (`2 + 2` becomes `4` at plan time)
- Partition pruning (skip partitions that can't match)
- Join strategy selection (e.g. broadcast vs sort-merge)

**Rule-based vs cost-based:** most of the above is **rule-based**. Physical planning mainly applies planner strategies. **Cost-based optimization (CBO)**, which uses table/column statistics for things like join reordering, is a separate feature that depends on collected statistics (off by default in OSS Spark). **Adaptive Query Execution (AQE)** then re-optimizes at runtime using actual shuffle statistics.

### When Lazy Evaluation Causes Confusion

```python
df = spark.read.parquet("/data/")
df_filtered = df.filter(F.col("status") == "active")
df_filtered.write.mode("overwrite").parquet("/output/")     # action -> Job A
df_filtered.filter(F.col("amount") > 100).show()            # separate action -> Job B
```

**Key insight:** two actions = two independent Jobs. Nothing is kept between them unless you explicitly `cache()`/`persist()`; the source is re-read and re-filtered.

---

## Part 2 — Transformations: Narrow vs Wide

### Narrow Transformations

Each output partition depends on **one** input partition, so no data moves between executors.

| Transformation | Why Narrow |
|---|---|
| filter() | Each row evaluated independently within its partition |
| withColumn() | Column computed from values in the same row |
| select() | Projection of columns from the same row |
| drop() | Removes **columns** (a projection) |
| dropna() | Removes rows with nulls, decided row by row |
| coalesce(n), n < current | Merges partitions locally without a full shuffle |

**Properties:**
- Each output partition is computed from one input partition
- No shuffle required
- Operations are pipelined within the same stage

### Wide Transformations

An output partition depends on data from **many** input partitions, so a shuffle is required.

| Transformation | Why Wide |
|---|---|
| groupBy().agg() / count() | Rows with the same key must be brought together |
| join() (sort-merge / shuffle-hash) | Matching keys may sit on different executors |
| join() (broadcast hash join) | **Exception:** the small side is broadcast, so the big side is not shuffled |
| repartition(n) / repartition(col) | Data is redistributed across partitions |
| sort() / orderBy() | **Range partitioning:** a sampling job picks key ranges, and each output partition receives one range. No executor needs all the data. |
| distinct() / dropDuplicates() | Duplicates must be found across all partitions |
| pivot() | Implemented as a groupBy aggregation, so it shuffles |

**Properties:**
- An output partition can depend on many input partitions
- Shuffle required (map output is written to local disk, then fetched over the network)
- A stage boundary is created at each Exchange

### DAG Implications

```
read -> filter -> withColumn                 [Stage 0: narrow ops, pipelined]
                     |
                 [SHUFFLE / Exchange]        (stage boundary)
                     |
              final aggregation ...          [Stage 1]
```

Stage 0 tasks write shuffle output. Stage 1 tasks read it.

---

## Part 3 — Plans and the DAG

### How the DAG Forms

Calling transformations only builds a **logical plan**; nothing is scheduled.

```python
spark.read.parquet("/data/")   # plan node 1
    .filter(...)               # plan node 2 (child: node 1)
    .withColumn(...)           # plan node 3
    .groupBy(...)              # plan node 4 (wide: needs a shuffle)
    .count()                   # still a transformation, returns a DataFrame
# Execution starts only when an action (collect, count(), write, ...) is called
```

When an action runs:
1. Catalyst produces the optimized physical plan.
2. The plan is turned into an RDD lineage graph.
3. The **DAGScheduler** splits that graph into **stages** at shuffle (wide-dependency) boundaries.
4. The TaskScheduler launches one task per partition of each stage.

### Why It's a DAG (Not a Tree)

A node can feed more than one downstream consumer:

```python
df_filtered = df.filter(F.col("status") == "active")
df_a = df_filtered.groupBy("region").count()
df_b = df_filtered.groupBy("category").count()
result = df_a.union(df_b).collect()
```

Logically, `df_filtered` is shared by two branches, which is a DAG shape. **But** unless you cache it, Spark generally **re-executes the scan and filter for each branch**. Spark only reuses identical subtrees in specific cases (e.g. reused exchanges or subqueries). Use `cache()` if you want it computed once.

### DAG to Stages

**Rule of thumb:** a shuffle boundary (Exchange) = a new stage.

This is not absolute:
- An Exchange can be **eliminated** when data is already suitably partitioned (e.g. bucketed tables, or successive operations on the same partitioning key).
- Broadcast hash joins avoid shuffling the large side.
- **AQE** can change join strategies, coalesce shuffle partitions, and split skewed partitions at runtime.

### Reading the DAG in the Spark UI

In the Jobs / Stages views:
- Each **stage** is a box containing the pipelined operations (RDD/operator names) it runs
- Edges show dependencies between stages, and a shuffle sits on each stage boundary
- The SQL/DataFrame tab shows the physical plan with runtime metrics per operator

---

## Part 4 — Physical Plan Execution

### Physical Plan vs Logical Plan

- **Logical plan:** *what* to compute (relational operators, independent of execution strategy)
- **Physical plan:** *how* to compute it (chosen algorithms such as HashAggregate, SortMergeJoin, BroadcastHashJoin, and the Exchanges required)

Both are trees of operators; the difference is the level of detail about execution.

### Reading explain() Output

```python
df.groupBy("region").count().explain()
```

Read plans **bottom to top**: the scan runs first. An illustrative default-format plan (exact operators vary by version, source, and whether AQE/Photon is active):

```
== Physical Plan ==
*(2) HashAggregate(keys=[region#1], functions=[count(1)])
+- Exchange hashpartitioning(region#1, 200)
   +- *(1) HashAggregate(keys=[region#1], functions=[partial_count(1)])
      +- *(1) ColumnarToRow
         +- FileScan parquet [region#1] ...
```

- The aggregation is split into a **partial** aggregate (before the shuffle; pre-combines within each input partition to shrink shuffle volume) and a **final** aggregate (after the shuffle; merges partial results per key).
- `*(1)` and `*(2)` are **different codegen stages**. Codegen cannot span an Exchange.
- With AQE on (default on recent Spark/Databricks), `explain()` before execution wraps the plan in `AdaptiveSparkPlan isFinalPlan=false`; the final plan is only known after runtime statistics are available.
- `explain("formatted")` prints a compact tree with **numbered operators** followed by a details section for each. It doesn't use the `*(n)` prefix.
- Two-phase aggregation is the usual shape, but not universal: `count(distinct ...)` adds extra phases, and the Exchange can be skipped if data is already partitioned correctly.

**Key symbols and operators in physical plans:**

| Symbol / Operator | Meaning |
|---|---|
| `*(n)` prefix | **Whole-stage code generation** is active for this operator; `n` is the codegen stage id. Operators sharing an id are fused into one generated function. |
| Exchange | Shuffle (stage boundary) |
| BroadcastExchange | Operator that broadcasts the small side of a join to executors |
| BroadcastHashJoin | The actual join used with a broadcast; no shuffle of the large side |
| SortMergeJoin | Default join for large-large joins (both sides shuffled and sorted) |
| HashAggregate | Hash-based aggregation (`partial_*` before an Exchange, plain function name after) |
| ObjectHashAggregate | Hash aggregation for non-fixed-width buffers (e.g. `collect_list`) |
| SortAggregate | Sort-based fallback when hash aggregation isn't applicable |
| FileScan / Scan | Reading data from storage |
| Filter | Predicate filter |
| Project | Column selection/expressions |
| TakeOrderedAndProject | `orderBy` + `limit`/`take`: each partition keeps only its top N, then results are merged (no full global sort) |
| ColumnarToRow | Converts columnar batches (e.g. Parquet vectorized reader) to rows |

**Databricks/Photon note:** everything above is OSS Spark. With Photon enabled, plans show Photon-specific operators, and Photon is a natively vectorized columnar engine.

**Exam trap:** the `*` prefix means whole-stage codegen only. It says nothing about shuffle or column lineage, and it can appear on operators both before and after an Exchange (with different ids).

### Shuffle Write and Shuffle Read

When a stage finishes, its output is written to local disk (shuffle write) so the next stage can fetch it (shuffle read):

```
Stage 0 (map tasks)
  |-- Task 0: process partition 0 -> write shuffle data locally
  |-- Task 1: process partition 1 -> write shuffle data locally
  ...
  [Shuffle write: to executor-local disk]
  [Network fetch: each reduce task pulls its segments from map outputs]
Stage 1 (reduce tasks)
  |-- Task 0: fetch its segment from every Stage 0 map output -> process
  |-- Task 1: fetch its segment from every Stage 0 map output -> process
  ...
```

**Shuffle write output:** sort-based shuffle writes **one data file plus one index file per map task**. The data file contains a segment for each reducer partition, and the index file records where each segment starts.
**Shuffle read input:** each reduce task fetches its own segment from **every** map task's output that contains data for it.

---

## Part 5 — Action Types and Their Implications

### Actions That Trigger Execution

| Action | Behavior | Driver Memory Impact |
|---|---|---|
| collect() | Returns all rows to driver | HIGH |
| toPandas() | Returns all rows to driver as a pandas DataFrame | HIGH |
| take(n) / head(n) | Returns first n rows to driver | LOW (n small) |
| first() | Returns first row | LOW |
| DataFrame.count() | Returns a single number | LOW |
| show() | Prints a small sample | LOW |
| write | Writes to storage | LOW |
| foreach(func) | Applies func to each row on executors | Depends on func |
| RDD.reduce(func) | Aggregates to a single value (RDD API) | LOW |

For DataFrames, aggregation is done with `groupBy().agg(...)` (a transformation) or `df.agg(...)`, followed by an action.

### Each Action = At Least One Job

Each action launches at least one Job. Multiple actions = multiple independent Jobs. A single action can occasionally launch extra jobs (e.g. the sampling job for `sort`, or `take(n)` scanning incrementally).

```python
df = spark.read.parquet("/data/")

count = df.count()                                   # Job 1
avg = df.select(F.avg("amount")).collect()           # Job 2 (re-reads data if not cached)
df.write.mode("overwrite").parquet("/output/")       # Job 3
```

**If you reuse the same data across several actions**, consider caching it:

```python
df_cached = df.filter(F.col("status") == "active").cache()
df_cached.count()     # Job 1: reads, filters, populates the cache
df_cached.collect()   # Job 2: reads from cache
```

`cache()` is worth it only when the data is reused and fits reasonably in memory/disk. On Databricks, the **disk cache** already accelerates repeated reads of Parquet/Delta files, so Spark caching is not always needed.

---

## Part 6 — Spark SQL Execution Internals

### How Spark SQL Processes a Query

```sql
SELECT region, COUNT(*) AS cnt
FROM orders
WHERE status = 'active'
GROUP BY region
ORDER BY cnt DESC
LIMIT 10
```

**Execution phases:**

1. **Parsing:** SQL string to an unresolved logical plan (AST)
2. **Analysis:** resolve tables/columns/types against the catalog to produce a resolved logical plan
3. **Logical optimization:** Catalyst rules produce the optimized logical plan
4. **Physical planning:** planner strategies produce physical plan(s) and select one (cost-based choices apply in specific places, e.g. join reordering when statistics exist)
5. **Code generation and execution:** whole-stage codegen, then tasks run on executors
6. **Adaptive re-optimization (AQE):** as shuffle stages complete, the remaining plan is re-optimized with real statistics

In this query, `ORDER BY ... LIMIT 10` is planned as `TakeOrderedAndProject`, so no full global sort is needed.

### Arrow and Python Data Transfer

- Regular Python UDFs move rows between the JVM and Python worker processes using **pickle** serialization.
- **Arrow** (opt-in via `spark.sql.execution.arrow.pyspark.enabled` in OSS; check Databricks defaults) makes `toPandas()`, `createDataFrame(pandas_df)`, and **pandas UDFs** far cheaper by sending columnar batches.
- Data still crosses a process boundary, so it is **not zero-copy**. Py4J is only the control channel between the Python driver process and the JVM; row data does not travel through it.
- Arrow transfer is about Python interop. It is not Spark's execution model.

### Whole-Stage Code Generation

Whole-stage codegen (introduced in Spark 2.0) fuses a chain of pipelined operators into a single generated function, avoiding per-row virtual calls and intermediate materialization:

```
Without codegen:  scan -> filter -> project -> aggregate   (each operator processes rows separately)
With codegen:     one generated function runs the whole pipeline over each row
```

**In explain output:** codegen shows as `*(n)` on operators, the same marker described in Part 4. Codegen cannot span an Exchange. It can also be skipped for some operators (e.g. Python UDFs) and for very wide schemas or oversized generated methods.

### Row-Based vs Columnar

Classic Spark execution is **row-based** with whole-stage codegen, plus a vectorized (batch) reader for Parquet/ORC. `ColumnarToRow` in a plan marks the conversion. **Photon** on Databricks is a native, vectorized, columnar execution engine.

---

## Part 7 — Common Performance Anti-Patterns

### Anti-Pattern 1: Global Sorts and Un-partitioned Windows

```python
# Bad: full global sort with no need for one
df.orderBy(F.col("timestamp").desc()).write.parquet("/tmp/x")

# Bad: window with NO partitionBy pulls every row into a single partition
from pyspark.sql.window import Window
w = Window.orderBy(F.col("timestamp").desc())
df.withColumn("rn", F.row_number().over(w)).filter("rn <= 10")

# Good: orderBy + limit is planned as TakeOrderedAndProject
# (each partition keeps only its top N, then results are merged)
df.orderBy(F.col("timestamp").desc()).limit(10)
```

For "top N per group", use `Window.partitionBy(group_col).orderBy(...)` so the work is distributed.

### Anti-Pattern 2: Multiple Actions on Uncached, Expensive Data

```python
# Reads and recomputes the source for every action
df.count()
df.filter(F.col("amount") > 100).collect()
df.select("region").distinct().collect()

# If the upstream work is expensive and reused, cache once
df_cached = df.cache()
df_cached.count()                                             # Job 1: populates cache
df_cached.filter(F.col("amount") > 100).collect()             # Job 2: uses cache
df_cached.select("region").distinct().collect()               # Job 3: uses cache
```

Caching is not free: it uses memory/disk, and it only helps if the data is actually reused.

### Anti-Pattern 3: Reading All Columns

```python
# Bad: SELECT * / carrying every column blocks effective column pruning
df = spark.read.parquet("/data/")
df.filter(F.col("status") == "active").select("*")

# Better: select only what you need
df = (
    spark.read.parquet("/data/")
    .select("status", "region", "amount")
    .filter(F.col("status") == "active")
)
```

The **order** of `select` and `filter` doesn't matter to Catalyst, which pushes both down automatically. What matters is whether you need all columns at all. Explicit control still helps when a source doesn't support pushdown or when the filter involves something Catalyst can't reason about (e.g. a Python UDF).

---

## Cross-References

- **Day 4:** Architecture, the Jobs/Stages/Tasks hierarchy established there
- **Day 6:** Shuffle, what happens at the Exchange boundary between stages
- **Day 7:** Memory, execution memory used during aggregation
- **Day 8:** Spark UI, seeing the physical plan visually in Query Profile
- **Day 3:** SQL Transformations, how joins and aggregations create stage boundaries
