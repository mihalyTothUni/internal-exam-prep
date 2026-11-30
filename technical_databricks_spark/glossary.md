# Spark & Databricks Interview Prep Guide
Yes it's made with AI. I checked the content and corrected it until it was OK to me but weigh how much you trust a junior checking Claude's work.

## How to use this guide

This guide regroups your glossary by how interviewers probe: first the mental model, then the engine, performance, storage, platform, governance and streaming. Every term from the original is kept and followed by confusable pairs, model answers and a troubleshooting playbook.

**Suggested study order (about 5 sessions):**

1. Code to tasks, architecture and the optimizer (sections 1 to 3).
2. Performance and the Spark UI (section 4). This is where most senior-level questions land.
3. Delta Lake, layout and maintenance (sections 5 and 6).
4. Pipelines, platform and governance (sections 7 and 8).
5. Streaming (section 9), then the confusable pairs, model answers and playbook (sections 10 to 12) as a final drill.

**The 60-second big picture.** A lakehouse keeps all data as Delta tables (Parquet files plus a transaction log) on cheap object storage, governed by Unity Catalog. Spark, running on Databricks compute, reads and writes those tables. The driver turns your code into a DAG of stages and tasks, Catalyst and AQE optimize it, and executors run one task per partition per core. Data is organized bronze to silver to gold. Streaming is the same engine on unbounded data, with checkpoints for recovery.

## 1. From code to tasks

This is the most common opening question: "What happens when I run this code?" The answer is a chain of containers, each smaller than the last: an application holds jobs, a job holds stages, and a stage holds tasks.

| Level | Created by | Boundary | Count rule |
| --- | --- | --- | --- |
| Application | A notebook session or submitted script | Ends when the driver stops | One driver plus its executors |
| Job | An action (count, collect, write) | One action, at least one job | Many per application |
| Stage | A shuffle boundary | Cannot start until its parent stage finishes | One more than the number of shuffles in the job (roughly) |
| Task | One partition of one stage | Runs on one core | Tasks in a stage = partitions |

**Worked example.** `df.filter(...).groupBy("k").count()` has one action, so one job. The filter is narrow and the groupBy is wide, so there is a shuffle and two stages. Stage 1 runs one task per input partition. Stage 2 runs one task per shuffle partition, which AQE may coalesce.

### Terms

- **Application.** One running Spark program with its own driver and executors, such as a notebook session or a submitted script. Everything below (jobs, stages, tasks) happens inside an application. It ends when the driver stops. *See also:* Job, Driver.
- **Job.** A unit of work triggered by an action, such as `count()`, `collect()` or a write. One application can contain many jobs, and each job is broken into stages. *Not to be confused with:* a Lakeflow Job (a scheduled workflow you configure, formerly Databricks Workflows), which is a different concept with the same name.
- **Stage.** A group of tasks that can run in parallel without moving data between machines. Spark cuts a job into stages at shuffle boundaries, and a stage cannot start until the previous stage it depends on has finished. *See also:* Shuffle, Task, DAG.
- **Task.** The smallest unit of parallel work: one stage's logic applied to one partition of data. Each task runs on a single core of an executor. The number of tasks in a stage equals the number of partitions. A stage's tasks run in parallel, not one after the other, and one task can contain many narrow transformations. *See also:* Partition, Core (slot), Executor.
- **DAG.** A Directed Acyclic Graph describes the steps of a job and their dependencies, with no loops. Spark builds it lazily from your transformations and only runs it when an action is called. The scheduler turns the DAG into stages and tasks. *Not to be confused with:* Query plan (the optimizer's view of the query, whereas the DAG is the scheduler's view of the execution).
- **Transformation.** An operation that defines a new dataset from an existing one, such as `select`, `filter`, `join` or `groupBy`. Transformations are lazy, so nothing runs when you call them. They only add steps to the plan. *See also:* Action, Lazy evaluation, Narrow vs wide.
- **Action.** An operation that triggers actual execution and returns a result or writes output, such as `count()`, `collect()`, `show()` or `write`. Each action starts at least one job. *See also:* Transformation, Job.
- **Lazy evaluation.** Spark records transformations and only runs them when an action needs a result. This lets the optimizer see the whole query and improve it, for example by dropping unused columns. A side effect is that errors often appear at the action, not at the line that caused them. *See also:* DAG, Catalyst.
- **Narrow vs wide transformation.** A narrow transformation (such as `filter` or `map`) needs data from only one input partition and needs no shuffle. A wide transformation (such as `groupBy` or `join`) needs data from many partitions, so it triggers a shuffle and a new stage. *See also:* Shuffle, Stage.

**Interview tip.** Name the trigger for each level out loud: action makes a job, shuffle makes a stage, partition makes a task. Interviewers listen for that chain.

## 2. Architecture and where Spark runs

Spark is one driver that plans and many executors that work, on machines handed out by a cluster manager. Parallelism is capped by total cores: 4 executors with 4 cores each give 16 slots, so you want at least 16 partitions to keep them all busy.

| Component | Role | Lives on | Failure impact |
| --- | --- | --- | --- |
| Driver | Runs your main program, builds the plan and DAG, schedules tasks, collects results | One process | Out of memory (for example after `collect()` on a huge result) can fail the whole application |
| Cluster manager | Allocates machines and resources | Separate service | Not applicable on Databricks, which hides it |
| Worker node | Provides CPU, memory and disk | A machine | Scale out by adding workers |
| Executor | JVM process that runs tasks and caches data | A worker node | Lives for the whole application |
| Core / slot | Runs one task at a time | An executor | Total cores set maximum parallelism |

### Terms

- **Spark.** Apache Spark is an open-source engine for processing large datasets in parallel across a cluster of machines. You write code in Python, SQL, Scala or R, and Spark splits the work into tasks and runs them in memory where possible. It covers batch, SQL, streaming and ML workloads. *Not to be confused with:* Databricks (the company and platform built on Spark), Hadoop (older storage and processing stack).
- **Cluster.** A group of machines (nodes) that work together as one computing resource. A Spark cluster has one driver and many workers, managed by a cluster manager that allocates resources. In Databricks, a cluster is created and managed through Compute.
- **Driver.** The process that runs your main program, builds the query plan and DAG, schedules tasks and collects results. It does not normally process the bulk of the data. If the driver runs out of memory (for example after collecting a huge result), the whole application can fail. *Not to be confused with:* JDBC driver (a client library for database connections).
- **Worker node.** A machine in the cluster that provides CPU, memory and disk to run Spark work. Each worker hosts one or more executors. Adding workers scales out processing capacity.
- **Executor.** A JVM process on a worker node that runs tasks and holds cached data in memory. Each executor has a fixed number of cores and memory, and it lives for the duration of the application. The driver sends it tasks and it reports results back.
- **Core / Slot.** A CPU core on an executor, and each core runs one task at a time. Total cores across all executors set your maximum parallelism. A good rule is to have at least as many partitions as total cores so none sit idle.
- **Local mode.** Spark runs entirely on a single machine, with driver and executors in one JVM, using threads as parallel slots. It needs no cluster and is ideal for learning, testing and debugging. It cannot scale beyond one machine. *Not to be confused with:* Client deploy mode, where a real cluster still does the work.
- **Cluster managers: Standalone, YARN, Kubernetes.** A cluster manager allocates machines and resources to Spark applications. Standalone is Spark's own simple manager, YARN comes from the Hadoop ecosystem, and Kubernetes runs Spark in containers. Databricks hides this choice and manages the cluster for you. *Not to be confused with:* Apache Mesos, a legacy manager that is now deprecated for Spark.
- **Client vs cluster deploy mode.** This setting decides where the driver runs. In client mode the driver runs on the machine that submitted the job, which is handy for interactive work. In cluster mode the driver runs inside the cluster, which is the usual choice for production jobs because it survives the submitter disconnecting. *Not to be confused with:* Local mode (everything on one machine, no cluster at all).
- **Spark Connect.** A client-server architecture (from Spark 3.4) in which a thin client sends DataFrame operations over gRPC to a remote Spark server that runs them. Your code no longer runs inside the driver process, so you can use Spark from an IDE, a notebook or an application with lighter dependencies and without version coupling to the cluster. Databricks Connect v2 is built on it. Some APIs, such as RDDs, are not available through it. *Not to be confused with:* Databricks Connect (the Databricks product built on Spark Connect), JDBC (a SQL-only interface), and client deploy mode (where the driver still runs on the submitting machine).

## 3. APIs and the optimizer

SQL and DataFrame code go through the same optimizer, so the choice of API rarely changes performance. What changes it is whether Catalyst can see inside your logic, which is why built-in functions beat UDFs. Three layers act in order: Catalyst plans before execution, AQE adjusts during it, and Photon (on Databricks) executes the work faster.

| Layer | When it acts | What it does |
| --- | --- | --- |
| Catalyst | Before the query runs | Logical plan, rule and cost optimization, physical plan |
| AQE | While the query runs | Re-plans from real shuffle statistics: merges small partitions, switches joins, splits skew |
| Photon | During execution | Native vectorized engine that replaces parts of JVM execution |

### Terms

- **SparkSession.** The entry point to Spark in your code, created once per application. Through it you read data, run SQL and configure the engine. In Databricks notebooks it already exists as the variable `spark`. *See also:* Application, DataFrame.
- **DataFrame.** A distributed table of rows with named, typed columns, and the main API in Spark. Because Spark knows the schema, Catalyst can optimize your operations. It is available in Python, SQL, Scala and R. *Not to be confused with:* a pandas DataFrame, which lives on one machine.
- **RDD.** The Resilient Distributed Dataset is Spark's original low-level abstraction: an immutable, partitioned collection of objects that can be rebuilt after a failure. It gives full control but no automatic optimization. Most modern code uses DataFrames instead. *Not to be confused with:* DataFrame (higher-level, optimized by Catalyst).
- **Dataset.** A typed version of the DataFrame, available in Scala and Java, that checks types at compile time. In Python and R only DataFrames exist. In Scala a DataFrame is simply a Dataset of generic rows.
- **Spark SQL.** The Spark module for running SQL and DataFrame queries through the same optimizer and engine. A SQL query and the equivalent DataFrame code produce the same plan. It also provides the catalog layer for tables and views.
- **Query plan.** The step-by-step strategy Spark uses to run a DataFrame or SQL query. It goes from a logical plan (what to compute) through optimization to a physical plan (how to compute it, such as which join type). You can inspect it with `explain()` or in the Spark UI. *Not to be confused with:* DAG (the scheduler's view of execution).
- **Catalyst.** Spark's query optimizer. It analyzes your query, applies rule-based and cost-based improvements (such as pushing filters down and pruning columns), and generates the physical plan. It works the same regardless of whether you wrote SQL or DataFrame code. *Not to be confused with:* Tungsten (the execution engine that generates efficient code and manages memory).
- **AQE, Adaptive Query Execution.** A Spark feature that re-optimizes the plan while the query runs, using real statistics gathered after each shuffle. It can merge small shuffle partitions, switch join strategies and split skewed partitions. It is enabled by default in recent Spark and Databricks versions. *Not to be confused with:* Catalyst (which plans before execution; AQE adjusts during it).
- **Photon.** A native, vectorized query engine that replaces parts of Spark's JVM execution on Databricks. It speeds up SQL and DataFrame workloads, especially scans, joins and aggregations, without code changes. It is enabled per compute resource and costs more per hour but often finishes faster. *Not to be confused with:* Catalyst (the optimizer that plans the query; Photon executes it).
- **Join strategies: broadcast vs sort-merge.** In a broadcast join, Spark sends a small table to every executor so the large table never has to be shuffled. In a sort-merge join, both sides are shuffled and sorted by the join key, which scales to large tables but is costlier. Spark picks automatically, and AQE can switch strategies at runtime. Broadcast can be instructed with the broadcast hint. *See also:* Shuffle, AQE, Data skew.
- **UDF, user-defined function.** Custom code you register to use inside DataFrame or SQL queries. Python UDFs run outside the JVM, and Catalyst cannot optimize them, so they are slower than built-in functions. Prefer built-in functions, or pandas UDFs when custom logic is unavoidable. Pandas UDFs are vectorized so they run faster (Databricks docs say up to 100x, because Apache Arrow cuts serialization costs). The optimizer cannot see inside the function, so it stays opaque .
- **Approximate functions.** Functions such as `approx_count_distinct` and `approx_percentile` return estimates instead of exact answers. They use compact sketches (HyperLogLog++ for distinct counts), so they need far less memory and shuffle less data than exact versions. You can tune the accuracy, for example with a maximum relative error parameter. *Not to be confused with:* Sampling (`sample`), which analyzes a random subset of rows instead of estimating over all of them.

## 4. Performance and data distribution

Most Spark performance problems come down to three things: too many or too few partitions, shuffles that move too much data, and skew that leaves one task running while every other core sits idle. The Spark UI is how you prove which one it is.

### Terms

- **Partition.** A chunk of a dataset that is processed by a single task on a single core. Spark spreads partitions across executors to work in parallel. Too few partitions waste cores, and too many add scheduling overhead. *Not to be confused with:* Table partitioning on disk (folder-per-value layout), which organizes stored files rather than in-memory work chunks. \
Initial number of partitions is dependent on read: by default data is split into \~128MB partitions (watch out for small files)\
By default, spark targets 200 partitions after a shuffle. AQE can merge adjacent small partitions after. Or split big ones when trying to join on a skewed key.
- **Repartition.** A transformation that changes the number of partitions, or redistributes by column values, through a full shuffle. Use it to increase parallelism or to even out data distribution. It is more expensive than coalesce but produces balanced partitions.
- **Coalesce.** A transformation that reduces the number of partitions by merging existing ones, avoiding a full shuffle. It is cheap and good for cutting the number of output files. It can leave partitions uneven and cannot increase the partition count. *Not to be confused with:* SQL `COALESCE()` (returns the first non-null value).
- **Shuffle.** The redistribution of data across the network so that related rows end up in the same partition, triggered by joins, `groupBy` and `repartition`. It writes to disk and moves data between executors, making it among the most expensive operations in Spark. It also marks the boundary between stages.
- **Data skew.** Uneven distribution of data where a few partitions or keys hold far more rows than the rest. Those few tasks run much longer and hold up the whole stage while other cores sit idle. AQE can split skewed partitions during joins.
- **Spill.** When an operation such as a shuffle, sort or aggregation does not fit in executor memory, Spark writes the excess to disk. It avoids out-of-memory failures but slows the task down. Spill shows up in the Spark UI and often points to too few or too large partitions.
- **Cache / persist.** Keeping a DataFrame in memory (and optionally on disk) so repeated use skips recomputation. It helps when you reuse the same intermediate result several times. It uses executor memory, so cache selectively and unpersist when done. Storage location for cache is memory plus disk; for persist it can be specified with arguments. *Not to be confused with:* Databricks disk cache, an automatic cache of remote files on worker local disks.
- **distinct vs dropDuplicates.** `distinct()` removes rows that are identical across all columns. `dropDuplicates()` with no arguments does the same, but `dropDuplicates(["col1", "col2"])` keeps one row per combination of those columns and keeps all the other columns too. Which row survives is not guaranteed, so use a window function with `row_number()` when you need to keep the latest or a specific row. Both require a shuffle. *Not to be confused with:* SQL `DISTINCT` on selected columns (returns only those columns, not whole rows), and `dropDuplicates` in streaming, which needs state and should be paired with a watermark.
- **Window function.** A SQL/DataFrame operation that computes a value for each row using a related set of rows (the window) without collapsing them, such as running totals, rankings (`RANK`, `ROW_NUMBER`) or `LAG`. You define it with `PARTITION BY` and `ORDER BY`. It differs from `GROUP BY`, which returns one row per group. *Not to be confused with:* Window in streaming (time-based buckets over events).
- **Spark UI.** A web interface that shows jobs, stages, tasks, executors, storage, SQL query plans and metrics for an application. It is the main tool for diagnosing slow queries, such as spotting skew, spill to disk or excessive shuffles. In Databricks it is available from the compute and notebook views.
- **Spark History Server.** A web service that shows the Spark UI for applications that have already finished. It reads event logs that applications write when event logging is enabled, so you can inspect jobs, stages and tasks after the fact. The live Spark UI disappears when the application ends. Databricks keeps the Spark UI available for terminated compute for a retention period, so you rarely set up your own. *Not to be confused with:* Spark UI (the live view of a running application).

**What to look at in the Spark UI.** In the Stages tab, compare the median and maximum task duration: a large gap signals skew. Check shuffle read and write sizes for excessive shuffles, and spill (memory and disk) for partitions that are too large. In the SQL tab, read the physical plan for the join type and for pushed-down filters.

## 5. Storage and table formats

A lakehouse is a data lake with warehouse features added on top, and Delta Lake is the layer that adds them: a transaction log over Parquet files. Expect the "lake vs warehouse vs lakehouse" question early, then "what does Delta add to Parquet?"

|  | Data Lake | Data Warehouse | Lakehouse |
| --- | --- | --- | --- |
| Data | Raw, structured and unstructured | Curated, structured | Both, one copy |
| Schema | On read | On write | Enforced by the table format |
| Transactions | None | ACID | ACID (Delta) |
| Cost and flexibility | Cheap, flexible | Costlier, rigid with raw data | Cheap storage, warehouse features |
| Main risk | Becomes a data swamp | Cost and lock-in | Needs table maintenance |

### Architecture terms

- **Data Lake.** A central store of raw data in open file formats (CSV, JSON, Parquet) on cheap object storage like S3 or ADLS. It holds structured and unstructured data and applies schema when data is read, not when it is written. The downside is weak reliability: no transactions, no easy updates, and a tendency to become a "data swamp". *Not to be confused with:* Data Warehouse (raw and flexible vs curated and strict).
- **Data Warehouse.** A system for structured, curated data optimized for SQL analytics and BI reporting. It enforces a schema on write and gives fast, reliable queries with ACID transactions, but storage and compute are usually costlier and less flexible with raw or unstructured data.
- **Lakehouse.** An architecture that puts warehouse features (ACID transactions, schema enforcement, governance, fast SQL) on top of data lake storage. One copy of data serves BI, data engineering and ML. Delta Lake is the technology that makes this work on Databricks.
- **Row vs column oriented storage.** Row-oriented storage keeps all values of one record together, which suits transactional lookups and writes. Column-oriented storage keeps all values of one column together, which suits analytics because queries read only the columns they need and compress well. Spark analytics favor columnar formats such as Parquet.
- **Parquet.** An open, columnar file format with built-in compression and column statistics, the default for analytical data in Spark. Reading only needed columns and skipping irrelevant chunks makes queries much faster than with CSV or JSON. Parquet files are immutable and carry no transaction support on their own. *Not to be confused with:* Delta Lake (adds a transaction log on top of Parquet files).

### Delta Lake terms

- **Delta Lake.** An open-source storage layer that adds ACID transactions, schema enforcement, time travel and efficient updates to Parquet files on object storage. It is the default table format in Databricks and the foundation of the lakehouse. *Not to be confused with:* Data Lake (a general storage concept) and Delta Sharing (a data-sharing protocol).
- **Delta table.** A table stored in Delta format: Parquet data files plus a transaction log folder. You query it with SQL or DataFrames like any table, and it supports `UPDATE`, `DELETE`, `MERGE` and time travel to earlier versions.
- **Delta log.** The `_delta_log` folder that records every change to a Delta table as ordered JSON commit files. Readers replay it to know which Parquet files make up the current version, which is how transactions and time travel work. It is the single source of truth for the table's state.
- **Checkpoint (Delta log).** A periodic Parquet snapshot of the Delta log's state, written every few commits (10 by default). Readers load the latest checkpoint and replay only the commits after it, instead of every JSON file. It speeds up reading table metadata. *Not to be confused with:* Checkpoint (Structured Streaming), which stores a stream's progress.
- **MERGE (upsert).** A Delta SQL command that updates matching rows, inserts new ones and optionally deletes others in one atomic operation. It is the standard way to apply change data to a table. Plain Parquet tables cannot do this.
- **Time travel.** Querying a Delta table as it was at an earlier version or timestamp, using the transaction log. It is useful for audits, debugging and rollback with `RESTORE`. It only works for versions whose files have not been vacuumed.
- **Schema enforcement and evolution.** Enforcement means Delta rejects writes whose columns or types do not match the table. Evolution means you can deliberately allow changes, such as new columns, with options like `mergeSchema`. Together they protect data quality while letting tables grow.
- **Change Data Feed.** A Delta option that records row-level changes (inserts, updates, deletes) between table versions. Downstream jobs can read only what changed instead of rescanning the table. It must be enabled on the table. *Not to be confused with:* Change data capture (CDC), the broader practice of capturing changes from source databases.

**Likely follow-up.** "How does Delta give you ACID on object storage?" Each write adds new Parquet files, then commits by atomically adding one ordered entry to the Delta log. Readers only trust files the log references, so a half-finished write is invisible.

## 6. Table layout and maintenance

For new Databricks tables, the answer to "how do you lay out the data?" is liquid clustering, with Optimize and Vacuum handling file upkeep. Know why each older approach (folder partitioning, Z-ORDER, bucketing) exists and why it was superseded.

| Approach | What it does | Status on Databricks |
| --- | --- | --- |
| Table partitioning (on disk) | Folder per column value, enables partition pruning | Fine for low-cardinality columns; high cardinality creates small files |
| Z-ORDER | Co-locates similar values via Optimize to improve data skipping | Older approach, largely superseded |
| Liquid clustering | Flexible, incremental clustering by chosen columns, changeable later | Recommended for new tables |
| Bucketing | Fixed number of hashed files to avoid join shuffles | Metastore tables only, not supported for Delta, rarely used |

### Layout terms

- **Table partitioning (on disk).** Splitting a table's files into folders by the values of one or more columns, such as date. Queries filtering on that column read only the matching folders (partition pruning). Partitioning on a high-cardinality column creates too many small files. Databricks says most tables under 100 TB do not need partitioning and recommends liquid clustering first. *Not to be confused with:* Partition (an in-memory chunk of work in Spark).
- **Small file problem.** Having huge numbers of tiny files slows reads, because each file adds listing and open overhead and often becomes its own task. It is common with streaming writes and over-partitioned tables. Fix it with Optimize, auto compaction or better layout.
- **Data skipping.** Delta stores min and max statistics per file for the first 32 columns of a table. Queries use them to skip files that cannot contain matching rows. It works best when similar values are stored close together, which is what clustering helps with.
- **Z-ORDER.** An option of Optimize that rearranges data so rows with similar values in chosen columns land in the same files. This improves data skipping for filters on those columns. It is the older approach, largely superseded by liquid clustering.
- **Liquid clustering.** A Delta feature that replaces both partitioning (on disk) and Z-ORDER with flexible, incremental clustering by chosen columns. You can change the clustering columns later without rewriting the whole table. Databricks recommends it for all new tables, and automatic liquid clustering can choose the keys from your query patterns. It is not combined with Z-ORDER or partitioning on the same table.
- **Bucketing.** A way to write a table so rows are hashed by a column into a fixed number of buckets (files), using `bucketBy(n, col)`. If two tables are bucketed the same way on the join key, Spark can join or aggregate them without a shuffle. It only works with metastore tables, is not supported for Delta tables and is rarely used on Databricks, where liquid clustering is preferred. *Not to be confused with:* Table partitioning (on disk), which makes a folder per value and can create very many folders, while bucketing has a fixed number of files.
- **Deletion vectors.** A Delta feature that marks rows as deleted or updated in a small side file instead of rewriting the whole Parquet file. It makes `DELETE`, `UPDATE` and `MERGE` faster. The files are physically rewritten later, for example during Optimize or with REORG TABLE ... APPLY (PURGE).

### Maintenance terms

- **Optimize.** A Delta command that compacts many small files into fewer larger ones, and can co-locate related data with Z-ORDER or liquid clustering. Fewer, bigger files make reads faster. It rewrites files but does not delete the old ones immediately. *Not to be confused with:* Catalyst/AQE query optimization, which tunes execution, not stored files.
- **Vacuum.** A Delta command that permanently deletes data files no longer referenced by the table and older than a retention period (7 days by default). It reclaims storage after updates, deletes and Optimize. FULL mode (the default) scans storage for unreferenced files, while LITE mode uses the transaction log. Once vacuumed, time travel to those older versions is no longer possible.
- **Predictive optimization.** A Databricks feature that automatically runs maintenance (Optimize, Vacuum and Analyze) on Unity Catalog managed tables when they are needed. It removes the need to schedule these jobs yourself, and it covers managed tables only, not external ones.

**Likely follow-up.** "Why does Vacuum break time travel?" Time travel reads old Parquet files through old log entries. Vacuum deletes files the current version no longer references, so those old versions have nothing left to read.

## 7. Pipelines and the Databricks platform

A typical internal design question is "how would you build an ingestion pipeline?" A strong answer follows the medallion pattern: Auto Loader lands bronze, Lakeflow pipelines (or Spark jobs) refine it to silver and gold, and everything is orchestrated by Lakeflow Jobs on the right compute. These belong to the Lakeflow family: Lakeflow Connect for managed ingestion connectors, Lakeflow pipelines for transformation, and Lakeflow Jobs for orchestration. Photon is covered in section 3.

| Layer | Contents | Typical tools |
| --- | --- | --- |
| Bronze | Raw ingested data | Auto Loader, Kafka and Structured Streaming |
| Silver | Cleaned, validated, joined | Lakeflow pipelines, MERGE |
| Gold | Aggregated, business-ready | Materialized views, SQL warehouses |

### Pipeline terms

- **Medallion architecture.** A design pattern that organizes lakehouse data into quality layers: Bronze (raw ingested data), Silver (cleaned, validated, joined) and Gold (aggregated, business-ready). Data improves step by step as it moves through the layers, usually via Delta tables. *Not to be confused with:* a physical system or product; it is a modeling convention, not a feature you switch on.
- **Auto Loader.** A Databricks source (`cloudFiles`) that incrementally ingests new files from cloud storage as they arrive. It tracks which files were already processed, handles schema inference and evolution, and scales to millions of files. It is the standard way to build bronze tables. Databricks recommends running it inside Lakeflow pipelines for most production ingestion.
- **Lakeflow pipelines.** A framework where you declare the tables you want and their transformations, and Databricks handles orchestration, dependencies, retries and data quality checks. It supports batch and streaming. Older material calls it Delta Live Tables (DLT), Lakeflow Declarative Pipelines or Lakeflow Spark Declarative Pipelines. Existing DLT code keeps working, and the Python module moved from dlt to pyspark.pipelines (imported as dp). It is built on open-source Apache Spark Declarative Pipelines (SDP), from Spark 4.1, and extends it with Databricks-only features.
- **Streaming table and materialized view.** Two table types managed by pipelines or SQL. A streaming table incrementally processes append-only sources. A materialized view stores the result of a query and refreshes it, using incremental computation where possible. *Not to be confused with:* A regular view, which stores only the query and recomputes every time.
- **Lakeflow Jobs.** The Databricks scheduler and orchestrator for running notebooks, scripts, pipelines and SQL as tasks with dependencies, schedules and alerts. Its three core concepts are jobs, tasks and triggers. Jobs normally run on a job compute that starts for the run and shuts down after. *Not to be confused with:* A Spark job (one action's work inside an application) and Spark tasks (unit of parallel work on a slot)

### Platform terms

- **Databricks.** A cloud data and AI platform, founded by the creators of Spark, that provides managed Spark, notebooks, jobs, SQL warehouses, governance and ML tooling. It runs on AWS, Azure or GCP and is built around the lakehouse approach. *Not to be confused with:* Spark (the open-source engine that Databricks builds on and optimizes).
- **Workspace.** The environment in Databricks where you work: notebooks, files, repos, jobs, dashboards and compute, organized in folders. An organization can have several workspaces, for example per environment or team, which can all attach to the same Unity Catalog metastore. *Not to be confused with:* Catalog (a data container, while a workspace holds code and resources).
- **Compute.** The Databricks term for the processing resources that run your code, such as all-purpose compute, classic jobs compute, SQL warehouses and serverless compute. You choose type, size and runtime version, and Databricks provisions the underlying machines.
- **Databricks Runtime.** The versioned image of software that runs on Databricks compute: Spark, Delta Lake, Python and Scala libraries and Databricks optimizations. You choose a runtime version when creating compute. Long-term-support versions are best for production. *Not to be confused with:* Apache Spark's own version, since each runtime bundles one.
- **Serverless compute.** Compute managed entirely by Databricks: it starts in seconds, scales automatically and you do not configure machines. It is available for notebooks, jobs and SQL. It trades some control and cost for convenience.
- **SQL warehouse.** Compute built for SQL queries, BI tools and dashboards through Databricks SQL. It comes in serverless, pro and classic types, all of which support Photon. Serverless also gets features such as Intelligent Workload Management. It is accessed with JDBC or ODBC drivers. *Not to be confused with:* Data Warehouse (the architecture), since a SQL warehouse is compute, not stored data.
- **MLflow.** An open-source platform, integrated in Databricks, for tracking machine learning experiments, packaging models and managing their lifecycle. Models can be registered in Unity Catalog. It is the main ML tool you will find in Databricks.
- **Connector.** A library or integration that lets external tools and languages talk to Databricks or to other systems from Spark. Examples include the Databricks SQL connectors for Python and Node, and Spark connectors for databases and Kafka. They handle authentication and data transfer so you do not write protocol code.
- **JDBC.** Java Database Connectivity is a standard API for connecting to relational databases and SQL endpoints. Spark can read from and write to databases over JDBC, and BI tools connect to Databricks SQL warehouses through a JDBC driver. Throughput depends on parallel reads, which you configure with partition options.

## 8. Governance

Unity Catalog is the single governance layer across workspaces, and its three-level namespace (`catalog.schema.table`) is the first thing to state. Most confusion in this area comes from three overloaded words: catalog, schema and metastore.

| Level | Name | Holds | Typical use |
| --- | --- | --- | --- |
| Top | Metastore | Metadata for catalogs, schemas, tables, permissions, storage locations (not the data) | One per cloud region, attached to many workspaces |
| 1 | Catalog | Schemas | Group by environment, business unit or team (`prod`, `sales`); main unit for isolation and permissions |
| 2 | Schema (database) | Tables, views, functions, volumes | Same thing as "database" in Databricks and Spark SQL |
| 3 | Table, view, volume | Data or files | Query as `catalog.schema.table` |

### Terms

- **Unity Catalog.** Databricks' unified governance layer for data and AI assets across workspaces. It provides one place for access control, auditing, lineage and discovery of tables, files, models and more, using a three-level namespace: `catalog.schema.table`. *Not to be confused with:* Hive metastore (the older workspace-local approach) and "catalog" as a single container inside Unity Catalog.
- **Metastore.** The top-level container for metadata in Unity Catalog: it stores definitions of catalogs, schemas, tables, permissions and storage locations (not the data itself). Typically there is one per cloud region, attached to many workspaces. In legacy Spark setups, the Hive metastore played this role.
- **Catalog.** The first level of the Unity Catalog namespace, used to group schemas, often by environment, business unit or team (for example `prod` or `sales`). It is the main unit for isolating data and assigning permissions. *Not to be confused with:* Unity Catalog (the whole governance system) and Spark's Catalyst optimizer.
- **Schema (database).** The second level of the namespace, a container of tables, views and functions inside a catalog. In Databricks and Spark SQL, "schema" and "database" mean the same thing here. *Not to be confused with:* Table schema (the column definitions of a single table).
- **Table schema.** The definition of a table's structure: column names, data types, nullability and sometimes constraints. Delta enforces it on write and supports controlled schema evolution when columns change. *Not to be confused with:* Schema (database), the namespace level that holds tables.
- **Managed vs external table.** For a managed table, Unity Catalog controls the storage location and deletes the data when you drop the table. For an external table, the data lives in a location you control, and dropping the table removes only the metadata. Managed tables are the default and recommended choice.
- **Volume.** A Unity Catalog object for governing files that are not tables, such as CSVs, images and libraries, in cloud storage. It lives under `catalog.schema` and gives file paths with permissions. It replaces most uses of DBFS. *Not to be confused with:* DBFS (the legacy Databricks File System; DBFS root and mounts are deprecated, though the dbfs:/ path scheme still works for volumes).
- **External location and storage credential.** A storage credential holds the cloud identity (such as an IAM role) used to access cloud storage. An external location ties a storage path to a credential so Unity Catalog can govern access to it. Together they let you manage external tables and volumes securely.
- **Data lineage.** A record of where data came from and where it flows, down to column level. Unity Catalog captures it automatically for queries and jobs. It is used for impact analysis, debugging and compliance.
- **Row filters and column masks.** Unity Catalog functions that restrict which rows a user sees, or hide or mask column values, based on who is querying. They enforce fine-grained access control without copying data.
- **Delta Sharing.** An open protocol for securely sharing live data with other organizations or platforms without copying it. Providers share Delta tables and recipients read them using standard clients, even outside Databricks. Unity Catalog manages shares and recipients on Databricks. *Not to be confused with:* Delta Lake (the table format).
- **Hive metastore, legacy.** The older metastore used by Spark and by Databricks before Unity Catalog. It is local to a workspace, uses a two-level namespace (`schema.table`) and has limited governance. New work should use Unity Catalog. *Not to be confused with:* Unity Catalog metastore (shared across workspaces, three-level namespace).

**Likely follow-up.** "What happens to the data when you drop a table?" Managed: Unity Catalog deletes the data. External: only metadata is removed and the files stay where they are.

## 9. Streaming

Structured Streaming runs the same query you would write for batch, incrementally, on an unbounded table. Interviews focus on recovery (checkpoints and offsets), late data (windows and watermarks), and the latency-versus-cost trade-off (triggers).

| Trigger | Behavior | Use when |
| --- | --- | --- |
| Default | Starts a new micro-batch as soon as the previous one finishes | Lowest micro-batch latency |
| `processingTime` | Runs at a fixed interval | Control cost and batch size |
| `availableNow` | Processes all data available at start (in several batches if needed), then stops | Incremental batch jobs on a schedule |
| `once` | Same, but in a single batch; deprecated | Avoid; use `availableNow` |
| `continuous` | Experimental low-latency mode with limited operators | Rarely |
| Real-time mode | Databricks option aimed at millisecond latency | Fraud detection, live personalization |

### Terms

- **Streaming.** Processing data continuously as it arrives rather than in one-off batches. It is used for use cases like monitoring, live dashboards and incremental ETL. Results update as new events come in, with latency ranging from minutes to milliseconds. The main difference from batch processing is that the incoming data is unbounded. *Not to be confused with:* Batch processing (finite data, run once or on a schedule).
- **Structured Streaming.** Spark's streaming engine, built on the DataFrame and SQL APIs. You write the same query as for batch, and Spark runs it incrementally on an unbounded table of arriving data, with exactly-once guarantees when sources and sinks support it. The default micro-batch mode processes small batches at short intervals. *Not to be confused with:* the older DStreams API (legacy).
- **Trigger and trigger types.** The setting that controls how often a streaming query processes data, and so the trade-off between latency and cost (see the table above). *Not to be confused with:* Lakeflow Jobs triggers (schedules or file-arrival events that start a job), which start a job run and are not related to Structured Streaming.
- **Output mode.** Defines what a streaming query writes each time: append (only new rows), update (rows that changed) or complete (the whole result table). The valid choice depends on whether the query aggregates and uses watermarks.
- **Checkpoint (Structured Streaming).** A storage location where a streaming query saves its progress: offsets read from the source and state of aggregations. If the query stops or fails, it restarts from the checkpoint without losing or duplicating data. Each query needs its own checkpoint location. *Not to be confused with:* Checkpoint (Delta log), a snapshot of table metadata.
- **Offset.** A position marker in a source (such as a Kafka partition) that says which records have been read. Structured Streaming stores offsets in its checkpoint so it can resume exactly where it stopped.
- **Kafka.** A distributed event-streaming platform that stores ordered streams of messages in topics and partitions. Producers write events, and consumers such as Spark read them at their own pace using stored offsets. It is one of the most common sources and sinks for Structured Streaming. *Not to be confused with:* a database; Kafka retains events for a set period and is not built for ad hoc queries.
- **Window in streaming.** A time-based grouping of events used for aggregations over a stream, such as counts per 5-minute interval. Types include tumbling (fixed, non-overlapping), sliding (overlapping) and session (gap-based) windows. Watermarks tell Spark how long to wait for late data before finalizing a window. *Not to be confused with:* Window function (row-based calculation in batch or SQL).
- **Watermark.** A threshold that tells Spark how late data may arrive before it is ignored. It lets Spark finalize windows and drop old state instead of keeping it forever. A longer watermark tolerates more lateness but uses more memory.
- **Stateful streaming.** Streaming operations that must remember information between batches, such as aggregations, deduplication and stream joins. Spark keeps this state in a state store and backs it up to the checkpoint. State that grows without bound is a common cause of failures, so use watermarks.
- **Real-time mode.** A newer Structured Streaming execution mode in Databricks aimed at very low latency (milliseconds) instead of the batch-interval delay of micro-batch mode. Records are processed continuously as they arrive, suited to use cases like fraud detection or live personalization. In the docs it is a trigger type, in Public Preview when checked in November 2026, with latency as low as 5 ms. It needs Databricks Runtime 16.4 LTS or above on classic compute (dedicated access mode, Photon off), supports update output mode only, and is also available in Lakeflow pipelines. Check current docs for supported operators, as the feature is evolving. *Not to be confused with:* Real-time analytics in general, and micro-batch mode (the default, higher-latency trigger).

**Likely follow-up.** "Your stream's memory keeps growing. Why?" Unbounded state: an aggregation, deduplication or stream join with no watermark never drops old keys. Add a watermark so Spark can finalize windows and discard state.

## 10. Commonly confused pairs

Interviewers like look-alike terms because a wrong answer shows shallow memorization. Each pair below has a one-line difference you can say aloud.

| Pair | The difference |
| --- | --- |
| Spark vs Databricks | Open-source engine vs the company and platform built on it |
| Data Lake vs Delta Lake | A storage concept for raw files vs a table format with a transaction log |
| Data Warehouse vs SQL warehouse | An architecture holding curated data vs compute that runs SQL |
| Parquet vs Delta Lake | Immutable columnar files vs Parquet plus a transaction log |
| Delta Lake vs Delta Sharing | Table format vs protocol for sharing data with other organizations |
| Driver vs JDBC driver | The process that plans and schedules Spark work vs a client library for database connections |
| Local mode vs client deploy mode | Everything on one machine vs a real cluster with the driver on the submitting machine |
| Spark job vs Lakeflow Job | One action's work inside an application vs a scheduled workflow you configure |
| DAG vs query plan | The scheduler's view of execution vs the optimizer's view of the query |
| Catalyst vs AQE | Plans before execution vs re-plans during it |
| Catalyst vs Tungsten | Optimizer vs execution engine that generates code and manages memory |
| Catalyst vs Photon | Optimizer that plans the query vs native engine that executes it |
| Partition (Spark) vs table partitioning | In-memory chunk of work vs folder-per-value layout on disk |
| Repartition vs coalesce | Full shuffle, any direction, balanced vs no shuffle, decrease only, maybe uneven |
| Coalesce (Spark) vs SQL COALESCE() | Reduces partitions vs returns the first non-null value |
| Cache vs Databricks disk cache | Your explicit in-memory (and disk) cache of a DataFrame vs automatic cache of remote files on local disks |
| distinct vs dropDuplicates(cols) | Whole-row dedupe vs one row per column combination, keeping all columns; neither guarantees which row survives |
| Window function vs window in streaming | Row-based calculation without collapsing rows vs time-based buckets over events |
| Schema (database) vs table schema | Namespace level holding tables vs column definitions of one table |
| Catalog vs Unity Catalog vs Catalyst | One namespace level vs the whole governance system vs the query optimizer |
| Unity Catalog metastore vs Hive metastore | Shared across workspaces, three levels vs workspace-local, two levels |
| Workspace vs catalog | Holds code and resources vs holds data |
| Volume vs DBFS | Governed files in Unity Catalog vs the legacy Databricks File System (root and mounts deprecated) |
| Checkpoint (Delta log) vs checkpoint (streaming) | Snapshot of table metadata vs a stream's offsets and state |
| Optimize vs Catalyst/AQE optimization | Compacts stored files vs tunes execution |
| Change Data Feed vs CDC | A Delta option recording row-level changes vs the broader practice of capturing changes from source databases |
| Streaming table vs regular view | Incrementally processed table vs stored query that recomputes every time |
| Materialized view vs regular view | Stored, refreshed result vs query only |
| Kafka vs a database | Retains events for a set period, not built for ad hoc queries vs a proper database |
| Bucketing vs table partitioning | Fixed number of hashed files vs a folder per value |
| Approximate functions vs sampling | Estimate over all rows with a sketch vs exact answer over a random subset |
| Spark Connect vs Databricks Connect vs JDBC | Client-server protocol vs the Databricks product built on it vs a SQL-only interface |
| Medallion architecture vs a product | A modeling convention, not a feature you switch on |
| Real-time mode vs micro-batch mode | Millisecond continuous processing vs default higher-latency trigger |
| Structured Streaming vs DStreams | Current DataFrame-based engine vs legacy API |
| Databricks Runtime vs Spark version | Bundle of Spark, Delta and libraries vs the engine version inside it |

## 11. Likely interview questions with model answers

Each answer is short enough to say in under a minute. Practice them aloud, then add one example from your own work.

**1. What happens when you run a Spark action?** Spark builds a DAG lazily from your transformations. The action triggers a job. The scheduler cuts the job into stages at shuffle boundaries, and each stage runs one task per partition on the executors' cores. The driver coordinates and collects results.

**2. Why is Spark lazy, and what does it buy you?** Transformations only record steps, so Catalyst sees the whole query before anything runs. It can prune columns, push filters down and pick join strategies. The trade-off is that errors surface at the action, not at the faulty line.

**3. Narrow vs wide transformations?** Narrow ones such as `filter` and `map` need one input partition and stay inside a stage. Wide ones such as `groupBy` and `join` need data from many partitions, so they shuffle and start a new stage.

**4. How do you choose between repartition and coalesce?** Coalesce to reduce partitions cheaply without a shuffle, for example before writing fewer files. Repartition when you need more partitions, balanced sizes, or to distribute by a column, accepting a full shuffle.

**5. A job has one task running for an hour while the others finished in minutes. What is it, and what do you do?** Data skew. Confirm in the Stages tab by comparing median and maximum task time. Fixes: let AQE split skewed partitions, broadcast the smaller side of a join, or repartition by a better key.

**6. Broadcast vs sort-merge join?** Broadcast sends a small table to every executor so the large side is never shuffled. Sort-merge shuffles and sorts both sides, so it scales to big tables but costs more. Spark chooses, AQE can switch at runtime, and you can force broadcast with a hint.

**7. Why are Python UDFs slow, and what is the alternative?** They run outside the JVM and Catalyst cannot optimize them. Prefer built-in functions. If you need custom logic, pandas UDFs are vectorized and faster, though still opaque to the optimizer. Both have a serialization overhead, vectorized UDFs are better i this sense because the JVM can send multiple rows at once.

**8. Lake vs warehouse vs lakehouse?** A lake is cheap raw storage with schema on read but no transactions. A warehouse is curated, schema on write, with ACID but higher cost. A lakehouse puts warehouse features on lake storage via Delta, so one copy serves BI, engineering and ML.

**9. What does Delta add to Parquet?** A transaction log. That gives ACID transactions, schema enforcement, time travel, and efficient `UPDATE`, `DELETE` and `MERGE`, none of which plain Parquet supports.

**10. How does time travel work, and when does it stop working?** Readers use the Delta log to find which Parquet files made up an earlier version. It stops once `VACUUM` has deleted those files, after the retention period (7 days by default).

**11. Optimize vs Vacuum?** Optimize compacts small files into larger ones and can cluster data, but keeps the old files. Vacuum permanently deletes unreferenced files older than the retention period to reclaim storage.

**12. Partitioning, Z-ORDER or liquid clustering for a new table?** Liquid clustering, the recommended choice on Databricks. It replaces both, can change clustering columns later without a full rewrite, and avoids the small-file trap of partitioning on a high-cardinality column.

**13. Explain the medallion architecture.** Bronze holds raw ingested data, silver is cleaned, validated and joined, gold is aggregated and business-ready. Quality improves layer by layer, usually through Delta tables. It is a modeling convention, not a product.

**14. How does Auto Loader work, and why use it?** It incrementally ingests new files from cloud storage, tracks which files were processed, handles schema inference and evolution, and scales to millions of files. It is the standard way to build bronze tables.

**15. What is Unity Catalog and how is data addressed?** The unified governance layer for access control, auditing, lineage and discovery across workspaces. Data is addressed as `catalog.schema.table`, under a metastore that is typically one per cloud region.

**16. Managed vs external table?** Managed: Unity Catalog controls storage and deletes the data on drop. External: you control the location, and drop removes only metadata. Managed is the default and recommended.

**17. How does a streaming query recover from failure?** It restarts from its checkpoint, which stores source offsets and aggregation state, so it neither loses nor duplicates data. Each query needs its own checkpoint location.

**18. What is a watermark and why do you need one?** It defines how late data may arrive before being ignored. It lets Spark finalize windows and drop old state. Without it, stateful operations keep state forever and eventually run out of memory.

**19. Micro-batch vs continuous or real-time?** Micro-batch processes small batches at intervals and is the default. Real-time mode in Databricks targets millisecond latency for cases like fraud detection, with limited operators, so check current docs before relying on it.

**20. A query is slow. Walk me through your diagnosis.** Open the Spark UI. Check the SQL tab for the physical plan: join type, pushed filters. Check Stages for skew (median vs max task time), shuffle sizes and spill. Then fix the cause: partition count, join strategy, file layout or skew. Use the History Server for finished runs.

**21. What are the 5 S's, and how do you use them?** Spill, Skew, Shuffle, Storage and Serialization. Use them as a checklist: measure which one dominates in the Spark UI, change one thing at a time, and measure again.

**22. Why can a hot key be fine in a sum but a problem in a window?** A sum is pre-aggregated per partition, so only one number per partition is shuffled. A window needs all rows of the key together, and AQE cannot split that partition. `collect_list` has the same gathering problem.

**23. Why is a Python UDF slow, and how does the Python code actually run?** The executor JVM sends data to a separate Python worker process and gets results back, so rows are serialized across the boundary and Catalyst cannot optimize the code. Prefer built-ins, then pandas UDFs, which work on batches.

**24. Why is a broadcast hint risky?** It always broadcasts the table, no matter how large it grows. A table that grows over time can eventually cause memory problems. The automatic choice adapts, the hint does not.

**25. You changed the clustering columns. Why didn't queries get faster?** `ALTER TABLE ... CLUSTER BY` only applies to new writes. Run `OPTIMIZE ... FULL` to rewrite the existing data. Similarly, `delta.dataSkippingStatsColumns` affects new statistics only, so call `ANALYZE` for existing data.

**26. Optimize ran, but storage grew****. Why?** Compaction writes new files and keeps the originals for time travel. Only `VACUUM` deletes them, after the retention period (counted in hours, 168 by default).

**27. Why did my streaming table refresh stop?** Rows already streamed were changed upstream (`UPDATE`, `DELETE`, `MERGE`, `INSERT OVERWRITE`). Delta writes a new file and removes the old one, so the stream cannot tell what to do and stops to be safe. Use `skipChangeCommits` (changes will not reach downstream), or `MERGE` from upstream, Auto CDC, or a full refresh.

**28. A stateful stream failed after you changed the query. How do you restart?** Changing a stateful operator breaks the checkpoint (`STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`). Start a new query with a new checkpoint and `modifiedAfter` set to the last ingested files' ingestion time, so there is a known starting point.

## 12. Troubleshooting playbook

Scenario questions follow one pattern: name the symptom, point to where you would see it, state the likely cause, then fix it. Use this table as the skeleton.

| Symptom | Where to look | Likely cause | Fix |
| --- | --- | --- | --- |
| One task far slower than the rest in a stage | Stages tab: median vs max task duration | Data skew on a join or group key | AQE skew handling, broadcast the small side, repartition by a better key |
| Cores idle while the job runs | Executors tab and task counts | Fewer partitions than total cores | Repartition to at least the number of cores |
| Huge scheduling overhead, many tiny tasks | Stage task count vs data size | Too many partitions, or the small file problem | Coalesce, Optimize, auto compaction, better layout |
| Slow stage with large shuffle read and write | Stage metrics: shuffle sizes | Avoidable wide transformation or large join | Broadcast small tables, filter early, "filter" in joins, reduce columns |
| Memory (and disk) spill on tasks | Stage metrics: spill | Partitions too large or too few | Increase partitions, give executors more memory |
| Driver out of memory | Driver logs, failed application | Collecting a huge result to the driver | Avoid `collect()`, write results out, aggregate first |
| Reads of a table are slow and scan too many files | Query plan and files read | Small file problem, poor clustering | Optimize, liquid clustering, check data skipping columns |
| Python code far slower than SQL equivalent | SQL tab: plan shows Python UDF | Opaque Python UDF | Built-in functions, or pandas UDF if unavoidable |
| Time travel query fails on an old version | Error on version or timestamp | Files removed by Vacuum | Keep retention longer than the history you need |
| Write rejected for column mismatch | Error message on write | Schema enforcement | Fix the data, or enable evolution deliberately with `mergeSchema` |
| Streaming job memory grows over time | Streaming query state metrics | Unbounded state with no watermark | Add a watermark to windows, deduplication and stream joins |
| Streaming job writes too many small files | Output table file counts | Frequent micro-batches writing tiny files | Larger trigger interval, auto compaction, Optimize |
| Streaming job reprocesses or loses data after restart | Checkpoint location | Shared or deleted checkpoint | One dedicated checkpoint location per query |
| Cannot find why a finished job was slow | Spark UI is gone | Application ended | Use the History Server, or the retained Spark UI for terminated compute on Databricks |

**Before you answer any performance scenario,** say what you would measure first. Interviewers reward the habit of confirming with the Spark UI before changing configuration.

## 13. Optimization method and the 5 S's

Sections 13 to 18 add detail from your internal training notes. Where a point is marked "check slides", the notes had a heading but no detail, so fill it in from the training material.

The method matters as much as the fixes: change one thing at a time, measure after each change, and let the platform do what it already does before you hand-tune.

**The 5 S's.** A checklist of the usual causes of slow Spark jobs: Spill, Skew, Shuffle, Storage and Serialization. This is the common Databricks list; check slides that it matches yours. In this guide: spill, skew and shuffle are in section 4, storage (small files, layout) in sections 5 and 6, and serialization (Python UDFs) in sections 3 and 16.

**Method, in order:**

1. **Change only one thing at a time.** Otherwise you cannot tell which change helped or hurt.
2. **Measure for improvement.** Compare run time, shuffle size and spill before and after, in the Spark UI.
3. **The platform handles a lot of fixes, so look for them first.** AQE, Photon, predictive optimization, auto compaction and automatic liquid clustering all act without code changes.&#32;
4. **Optimize what is left:**
   - Join choice (broadcast vs sort-merge).
   - Skew in a window or `collect_list`.
   - Join key.
   - Custom code: do not put it into a loop.

**Spark UI, SQL/DataFrame tab.** Click an operation in the SQL/DataFrame tab to see its flowchart (the query plan with metrics per operator). Use it to find the operator that dominates the time.

**`show()`, `collect()` and `display()` left in production code.** They force execution and pull results to the driver, so they cannot be combined into one proper query plan. They are an instant performance killer. Remove them before code goes to production.

**`DESCRIBE` commands.**

| Command | Shows |
| --- | --- |
| `DESCRIBE TABLE` | The schema (columns and types) |
| `DESCRIBE EXTENDED` | Schema plus a dump of table properties (such as `autoOptimize` settings) |
| `DESCRIBE DETAIL` | Partitioning, properties and other physical details of a Delta table |

## 14. Write size, file layout and maintenance details

The write size problem is about how big the files are that each write produces, and what keeps them healthy afterwards. Several settings look similar but apply to different operations, which is a favorite interview trap.

| Mechanism | Applies to | What it does |
| --- | --- | --- |
| Target file size | `OPTIMIZE` | Size `OPTIMIZE` aims for; individual writes use their own sizes |
| Optimized writes (`optimizeWrite` property) | Append writes only | Shuffles data before writing to produce better-sized files |
| `MERGE`, `UPDATE`, `DELETE` | Always | Always use optimized writes, whatever the property says |
| Auto compaction | After a write | An Optimize commit between writes that merges small files after they are written |
| `OPTIMIZE` | On demand | Compacts files; with clustering, co-locates data |
| Predictive optimization | Managed tables | Runs these for you |

### Details

- **Auto compaction.** It runs an Optimize commit between writes and merges small files after they are written. It reduces the small file problem but does not remove the need for `OPTIMIZE` on large tables.
- **Compacting does not free storage.** Compaction writes new, larger files, but the original files are kept for time travel. Only `VACUUM` deletes them. If storage is the problem, compaction will not fix it alone or immediately. Call `VACUUM` oncet the retention period has passed.
- **`ALTER TABLE ... CLUSTER BY`.** Changing the clustering columns only applies to new writes. To rewrite the existing data, call `OPTIMIZE ... FULL`.
- **`delta.dataSkippingStatsColumns` and `ANALYZE`.** The table property sets which columns Delta collects statistics for, but only for new statistics. Call `ANALYZE` to recompute statistics on existing tables. By default Delta tracks the first columns of the table.
- **Optimize vs REORG.** `OPTIMIZE` compacts small files and applies clustering. `REORG TABLE` rewrites files to apply a table change, for example `REORG TABLE ... APPLY (PURGE)` to physically remove rows that deletion vectors only marked as deleted. Think **performance vs maintenance.**
- **Vacuum counts in hours.** The retention clause is in hours, for example `VACUUM t RETAIN 168 HOURS`. The 7-day default is 168 hours, and shorter retention trips a safety check because it can break readers and time travel.
- **If overwriting, edit the minimal amount of data.** Overwrite only today's logs in the nightly run, not the whole week. A smaller overwrite means fewer files rewritten, less to vacuum and less disruption to time travel.
- **`avg()` vs `count(*)`.** `count(*)` can be answered from Delta statistics without reading the data, while `avg()` needs every row of the column. Prefer metadata-answerable aggregates when they are enough.

## 15. Joins, skew and aggregation behavior

The pattern in this section: know exactly what AQE can and cannot fix, and which aggregations are safe on a hot key. AQE helps with skewed joins, but not with a window over a hot key.

| Situation | Behavior |
| --- | --- |
| Hot key in a `sum` | Not a problem: each partition adds up its own total and only that number is shuffled |
| Skewed join key | AQE can split the skewed partitions |
| Window on a hot key | AQE cannot split it: a window needs all rows of its partition in one task |
| `collect_list` on a hot key | Skew risk, because all values for the key must be gathered together |
| Join strategy changes at runtime | AQE switches the strategy after part of the shuffle has already happened |
| Broadcast hint | The table is always broadcast, however large it grows |

### Details

- **Hot key in a sum.** Spark adds up the partition total first and sends only that number across the network, so a hot key does not overload one task. Aggregations that must gather all values (such as `collect_list`) do not get this benefit.
- **AQE switches join strategy at runtime.** It decides using real statistics gathered after the shuffle stage, so part of the shuffle has already begun or finished by the time it switches. That is why a good initial choice still matters.
- **AQE can split skewed partitions, but not a window on the hot key.** For joins, AQE splits an oversized partition into smaller ones. A window function with `PARTITION BY` on the hot key needs every row of that key together, so there is nothing to split. Look at the key or the window design instead.
- **Broadcast hint means ALWAYS broadcast.** Unlike the automatic choice, the hint forces the broadcast regardless of the table's current size. Be careful as the table grows, because a hinted table that becomes large can cause memory problems on the driver and executors.
- **Join key.** After choosing the strategy, check the key: a skewed or low-cardinality key hurts every strategy.
- **Custom code, not in a loop.** Do not put per-item custom code into a loop on the driver. Express it as one DataFrame operation so Spark can plan and parallelize it.

## 16. UDFs and executing Python in workers

A Python UDF is slow because every row (or batch) crosses a process boundary: data leaves the JVM, is processed by a Python process, and comes back. This is the serialization in the 5 S's, and it is why built-in functions win.

**How Python code runs on the cluster.** The executor is a JVM process. For Python UDFs it hands the data to a separate Python worker process on the same machine, the Python code runs there, and the results are sent back to the JVM. Catalyst cannot look inside this code, so it cannot optimize it, and Photon cannot execute it.

| UDF type | Where it runs | Speed and optimization |
| --- | --- | --- |
| Built-in function | Inside the engine (JVM or Photon) | Fully optimized by Catalyst |
| SQL function | Inside the engine | Fully optimized by Catalyst |
| Scala or Java UDF | In the JVM | No Python hop, but opaque to Catalyst |
| Python UDF (row-at-a-time) | Python worker, one row at a time | Slowest; one row at a time; opaque (Arrow transport by default in Spark 4.2) |
| pandas UDF | Python worker, vectorized on batches (Apache Arrow) | Much faster than a Python UDF (docs: up to 100x); still opaque |

**Rule of thumb.** Use a built-in function if one exists. If custom logic is unavoidable, prefer a pandas UDF over a plain Python UDF. Never loop in Python over rows or items when one DataFrame operation can do the job.

## 17. OLTP vs OLAP

Real systems use both: transaction data lands in an OLTP system, then gets ingested into an OLAP system for analytics. Spark is OLAP.

|  | OLTP (Online Transaction Processing) | OLAP (Online Analytical Processing) |
| --- | --- | --- |
| Examples | Classic databases (Oracle, MySQL) | Spark |
| Storage | Row-based | Column-based |
| Schema | Schema on write | Schema on read, which allows `_rescued_data` for values that do not fit |
| Optimized for | Writes: many small writes | Reads: an analyst presses buttons on a dashboard and new queries arrive |
| Write behavior | A transaction blocks space first, writes after | Not optimized for small writes (columnar oriented storage) |
| Scaling reads | Read replica | Columnar scans with projection pruning |

### Details

- **Projection pruning.** Column-based storage lets a query read only the columns it needs. This is why Parquet and Delta suit analytics. See section 5.
- **Rescued data.** With schema on read, data that does not match the expected schema can be kept in a rescued data column instead of failing the load or being dropped. Auto Loader uses it in rescue schema evolution mode.
- **Read replica.** An OLTP database copies its data to a replica so heavy reads do not slow transactions. In the combined picture, the OLAP system plays that role at larger scale.
- **How the two connect.** Data flows from OLTP sources into the lakehouse (often through Auto Loader or streaming), where bronze, silver and gold layers prepare it for analysts. See section 7.

## 18. Declarative pipelines and streaming operations

The hardest interview questions here are about failure: why a stream stopped, and how to restart it safely. The pattern behind both answers is the same: when the source or the query changes in a way the checkpoint cannot absorb, the stream stops, and you recover with a known starting point.

### Pipeline building blocks

- **Flow.** A query that writes to a streaming table. One flow writes to only one table, while many flows may write to the same table.
- **Streaming table.** Incrementally processes append-only sources. See section 7.
- **Materialized view.** Stores a query result and refreshes it, using incremental computation where possible.
- **Incremental update and what prevents it.** A materialized view refreshes incrementally when it can, and otherwise recomputes fully.  Only serverless compute supports incremental refresh. Non-deterministic operations, Volume sources, aggregating `FLOAT` or `DOUBLE` types all force a full recompute. (cast to `DECIMAL`) (Not an exhaustive list)\
Cost model can still decide running a full recomputation is better, even when incremental is allowed.
- **Checkpoints.** Streaming progress is stored in a checkpoint. In pipelines, Databricks manages it for you. See section 9.
- **ONCE.** A one-time run, a flow that runs a single time, such as a backfill.

### Why a streaming table refresh fails and stops

**Cause.** Rows that have already been streamed were edited upstream with `UPDATE`, `DELETE`, `MERGE` or `INSERT OVERWRITE`. Delta does not delete in place: it writes a new file and removes the old one. The stream then sees a changed source and does not know what to do: re-emit? delete? change?

**Behavior.** It stops the stream to be safe.

| Recovery option | What it does | Catch |
| --- | --- | --- |
| `skipChangeCommits` | Skips the commits that changed existing data and still reads the `INSERT` commits properly | The change does not arrive downstream. The table should be append-only after all |
| `MERGE` from upstream | Applies the changes to the downstream table | Needs the changes to be available |
| Auto CDC | Propagates changes as change data | Needs a change feed to read |
| Full refresh | Rebuilds the table from the source | Most expensive |

### Stateful queries: what to do when they fail

**Rule.** Changing a rate limit is allowed. Changing a stateful operator is forbidden for an existing checkpoint.

**Example from the notes.**

1. The original query used dedupe.
2. It was changed to `dedupeWithinWatermark` to avoid unbounded state.
3. The checkpoint stores the dedupe state, but the new query expects `dedupeWithinWatermark` state.
4. Result: `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`.
5. On serverless, a failed Python stream fails the whole cell, even if the error is caught.

**Fix.** Start a new query with `modifiedAfter` set to the ingestion time of the last ingested files, so Auto Loader reads only files modified after that point. Use a new checkpoint, which keeps the correct dedupe with watermark state going forward.

**Takeaway.** A changed stateful operator means a new checkpoint plus a known starting point.
