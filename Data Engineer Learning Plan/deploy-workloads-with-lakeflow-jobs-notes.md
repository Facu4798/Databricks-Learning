
<style>
/*
databricks red #FF3621
databricks grey #1B3139
comment grey #37515a
databricks dark grey #122025
databricks logo link
https://cdn.jsdelivr.net/gh/homarr-labs/dashboard-icons/png/databricks.png
*/

body {
  background: #122025;
  background-attachment: fixed;
  background-size: cover;
  color: #FFFFFF;
  padding: 2em;
  position: relative;
}

body::before,
body::after {
  content: "";
  position: fixed;
  width: 70vmin;
  height: 70vmin;
  background-image: url("https://cdn.jsdelivr.net/gh/homarr-labs/dashboard-icons/png/databricks.png");
  background-size: contain;
  background-repeat: no-repeat;
  opacity: 0.05;
  pointer-events: none;
  z-index: -1;
}

body > * {
  position: relative;
  z-index: 1;
}

body::before {
  top: -35vmin;
  left: -35vmin;
}

body::after {
  bottom: -35vmin;
  right: -35vmin;
}

th {
  color: #FF3621;
}

table,
pre,
code {
  background-color: #252525;
}

table {
  display: block;
  width: fit-content;
  max-width: 100%;
  margin: 0 auto 1em;
  overflow-x: auto;
  white-space: nowrap;
}

pre {
  display: block;
  width: fit-content;
  max-width: 100%;
  margin: 0 auto 1em;
  overflow-x: auto;
}

pre code {
  white-space: pre;
}

.hljs-keyword,
.hljs-built_in {
  color: #FF3621;
}

.hljs-comment {
  color: #5d7d89;
}

.hljs-string {
  color: #8C1D0A;
}

h1 {
  color: #FF3621;
  font-size: 3em;
}

h2 {
  color: #FF3621;
}

h3 {
  color: #FFFFFF;
}
</style>

# Deploy Workloads with Lakeflow Jobs

This course teaches how to orchestrate and automate data, analytics, and AI workflows using **Lakeflow Jobs** as a unified orchestration platform within the Databricks ecosystem — designing DAG-based workloads, configuring scheduling, implementing conditional/iterative task logic, and applying production best practices.

---

## Module 1: Introduction to Data Engineering in Databricks

### A. Data Engineering in Databricks

#### A1. Data Engineering Platform Overview

It all begins with optimized storage using **Delta Lake**, **Parquet**, or **Iceberg**, built upon by unified governance with **Unity Catalog**, and powered by **Lakeflow** to deliver end-to-end, high-quality data engineering for analytics and AI.

**Lakeflow** — unified data engineering for the Data Intelligence Platform — has three components:

| Component | Purpose |
|---|---|
| **Connect** | Efficient ingestion connectors |
| **Apache Spark Declarative Pipelines (SDP)** *(previously DLT)* | Accelerated ETL development |
| **Jobs** *(previously Workflows)* | Reliable orchestration for analytics and AI |

All three run on the industry-leading data processing engine (**Apache Spark + Structured Streaming**), governed by **Unity Catalog**, and stored on **Delta Lake / Parquet / Iceberg**.

#### A2. Lakeflow Jobs

This course focuses specifically on **Lakeflow Jobs** — the orchestration component.

### B. What is Lakeflow Jobs?

#### B1. Ways to Orchestrate Your Workloads

There is a fundamental challenge in modern data architecture: choosing the right orchestration approach for lakehouse workloads. Teams often reach for external orchestrators (Apache Airflow, Prefect, Dagster, and similar tools) to coordinate work across the Databricks Data Intelligence Platform (BI & Data Warehousing, Data Engineering, Data Streaming, Data Science & ML).

#### B2. External Orchestrators Create Challenges

It's difficult to work with external orchestration tools because they introduce productivity, quality, and reliability challenges:

- Data teams are less productive
- Bad data lowers the value of downstream applications
- Higher cost of ownership and lower reliability

#### B3. What is Lakeflow Jobs?

**Lakeflow Jobs** provides unified orchestration for data, analytics, and AI on the Data Intelligence Platform, with three key benefits:

- **Simple authoring**
- **Actionable insights**
- **Proven reliability**

It sits above Data Ingestion & Transformation, Data Warehousing, and Machine Learning, running on the Processing Engine (Photon), governed by Unity Catalog, and stored on Delta Lake / Iceberg.

#### B4. Architecture of Lakeflow Jobs

Lakeflow Jobs architecture combines:

- **Triggers** — Scheduled, Continuous, File Arrival, Table Updates
- **Control Flow** — task dependency logic within a workflow
- **Observability** — monitoring of workflow execution
- **Compute** — the compute powering the workflow

These feed into a **Workflow** (a DAG of tasks), which in turn powers **ETL**, **ML/AI**, and **Analytics/BI** outcomes.

---

## Module 2: Lakeflow Jobs Core Components

### A. Building Blocks of Lakeflow Jobs

#### A1–A2. Jobs and Tasks: A Hierarchical Relationship

Each **job** consists of one or more **tasks**, which are the individual units of work that make up the job. Jobs can include task types such as Databricks Notebooks, Spark Declarative Pipelines, SQL Files/Queries, Python Scripts, Python Wheels, AI/BI Dashboards, Spark Submit, dbt, Java JAR files, and Power BI.

#### A3. Task Configuration Options

With Jobs, you can set a particular task. We have different options available based on the task type, such as:

- Defining path
- Adding libraries
- Adding parameters
- Enabling notification

All options are specific to the selected task type.

#### A4. Task Types: Notebook and SQL

Based on the task type selected, you get specific options. For a **Notebook Task**, example options include Source, Path, and Compute options.

#### A5. Languages Supported

Lakeflow Jobs supports **Python**, **Scala**, **Java**, **R**, and **SQL**.

#### A6. Jobs Orchestration: Control Flow, Triggers, and Compute

- Jobs consist of one or more Tasks
- Control flows can be established between Tasks
- Jobs supports different Triggers
- Jobs run on Compute

#### A7. Compute Options

Jobs can be executed on different compute:

| Compute | Best for | Notes |
|---|---|---|
| **Interactive Clusters** | Development, ad-hoc analysis & exploration | Can be shared by multiple users; should not be used in production as they are not cost-efficient |
| **Job Clusters** | Production grade & operational use-cases | ~50% cheaper than interactive since they terminate when the job ends, reducing resource usage and costs; subject to cloud provider start-up times; the same cluster can be reused across tasks for better price performance |
| **Serverless** | Simple, fast, reliable, cost efficient | A fully managed service that is operationally simpler and more reliable; provides faster clusters & auto-scaling capabilities for a better user experience at lower cost; out-of-the-box performance optimizations give a lower overall TCO |
| **SQL Warehouse** | Compute for SQL queries and BI, serverless by default | Purpose-built for SQL queries, dashboards, and BI; can be attached to a notebook as well; high concurrency + autoscaling via Intelligent Workload Management for consistent low latency; auto-start/auto-stop and adjustable cluster size help control costs |

#### A8. Serverless Performance Mode

Job configuration includes a **Performance optimized** toggle for Serverless compute, alongside Schedules & Triggers and Job parameters settings.

#### A9. Selecting Compute

A job can have one or more tasks inside it, and each task can be assigned its own compute resource. Tasks in the same job can either share the same compute or use different compute as required — options are **All Purpose Cluster**, **Serverless**, or **Job Cluster**.

### B. Task Orchestration

#### B1. What is a DAG?

A **DAG (Directed Acyclic Graph)** is a conceptual representation of a series of activities, including data processing flows:

- **D**irected — unambiguous direction for each edge
- **A**cyclic — contains no cycles
- **G**raph — collection of vertices connected by edges

```mermaid
flowchart LR
    T1[Task-1] --> T2["Task-2 (Depends On: Task-1)"]
    T1 --> T3["Task-3 (Depends On: Task-1)"]
    T2 --> T4["Task-4 (Depends On: Task-2, Task-3)"]
    T3 --> T4
```

#### B2. Task Orchestration Overview

Databricks Jobs supports task orchestration:

- **Run multiple tasks** — the ability to run multiple tasks as a Directed Acyclic Graph (DAG)
- **Orchestrate tasks** — using the Databricks UI, API, SDK, or Databricks Asset Bundles

You can define the order of execution of tasks in a job by configuring task dependencies, creating a DAG of task execution.

#### B3. Common Workloads Patterns

| Pattern | Shape | Typical use |
|---|---|---|
| **Sequence** | Linear chain of tasks | Data transformation/processing/cleaning; Bronze/Silver/Gold tables |
| **Funnel** | Multiple tasks converge into one | Multiple data sources; data collection |
| **Fan-out** | One task branches into several | Fan-out/star pattern; single data source; data ingestion and distribution |

```mermaid
flowchart TB
    subgraph Sequence
        direction TB
        S1[ ] --> S2[ ] --> S3[ ]
    end
    subgraph Funnel
        direction TB
        F1[ ] --> F4[ ]
        F2[ ] --> F4
        F3[ ] --> F4
    end
    subgraph "Fan-out"
        direction TB
        O1[ ] --> O2[ ]
        O1 --> O3[ ]
        O1 --> O4[ ]
    end
```

---

## Module 3: Course Project

The course project is a hands-on retail data processing pipeline that demonstrates all the concepts covered in the course, built across seven steps:

1. **Cloud Storage** — raw retail data landing zone
2. **Ingesting Data**
3. **Joining Data**
4. **If/Else Block**
5. **For Each Task**
6. **Transforming Data**
7. **Dashboard Creation**

## Demo — Creating a Job Using Lakeflow Jobs UI

This demo builds the first piece of the retail pipeline: a two-task job that ingests raw retail data into bronze tables.

**Source data:** the retail dataset (`db_academy_retail`) provides three raw tables — customers, sales, and orders — landed as a schema matching the user's own name under `db_academy` in Unity Catalog. Each task in this demo pulls from one of these source tables.

**Building the job:**

- **Task 1 — `ingesting_orders`** (Notebook task): source is Workspace, path points at a notebook, compute is Serverless. Enabling **Performance optimized** matters here — without it, a job's first run can take several minutes just to initialize, since it has to provision compute from scratch.
- **Task 2 — `ingesting_sales`** (SQL query task): unlike a notebook task, a SQL query task only offers a **SQL warehouse** for compute — there's no option to pick a job/all-purpose cluster. A SQL query must be saved in the query editor before it can be referenced from a job, or it won't show up as selectable.
- Lakeflow Jobs will sometimes infer a dependency between two tasks that don't actually depend on each other (e.g., because one was created while the other was open) — it's worth double-checking and unchecking any dependency that isn't real.

**Task types available beyond Notebook and SQL query** include: Python script, Python wheel, Pipeline (ETL), dbt, and, under an "Advanced" section, **Run Job**, **If/else**, and **For each** — all covered in later modules.

**Monitoring a run:** the Runs view shows the job as a DAG (each task as a node) or as a **timeline** (which shows exactly when each task started and finished, alongside the job's own start/end). Task and job status is color-coded: a blinking green node is still running, solid vibrant green means success, red means failure, and gray means the task was skipped.

Once the job succeeds, the ingested data lands as `orders_bronze` and `sales_bronze` tables in the target schema — the "bronze" suffix marking them as the first (raw ingestion) layer of the medallion pattern this project builds toward.

---

## Module 4: Creating and Scheduling Jobs

### A. Common Task Configuration Options

#### A1. Overview – Major Categories

There are three major categories of task configuration options:

- **Parameters & Dynamic Value References**
- **Notification Alerts**
- **Retries**

#### A2. Parameter Overview – Types

**Task Parameters** — a key-value pair defined at the task level.

- Task Parameters are key-value pairs that let you pass values into tasks
- Support advanced orchestration

**Setting Parameter Values (UI):**

- *Setting Job Parameters* — in your job, go to the Parameters section and add key–value pairs at the job level
- *Setting Task Parameters* — go to the specific task in the job, go to parameters within the task configuration (alongside task name, type, and path), and add the key–value pairs

**Accessing Parameter Values in a Task:**

- Access both task and job parameters in notebook tasks with `dbutils.widgets.get`
- Retrieval methods vary by task type, such as notebook, SQL, or Python wheel

```python
catalog = dbutils.widgets.get("catalog_name")
schema = dbutils.widgets.get("schema_name")
```

#### A4. Dynamically Setting and Accessing Task Parameters

**Task Values** are dynamic key-value pairs that tasks create and share during workflow execution.

```python
dbutils.jobs.taskValues.set(
    key = "catalog_name",
    value = "dbacademy"
)
```

You reference specific upstream task parameter values into downstream tasks:

```python
dbutils.jobs.taskValues.get(
    taskKey = "task-name",
    key = "catalog_name"
)
```

#### A5. Dynamic Value References

Dynamic Value References allow referencing values at runtime from the job and task context (e.g., task outputs, parameters, task values, run metadata).

#### A6–A7. Notification Alerts

**Notification Configurations** can be set at two levels:

- **Job Level Notifications** — a notification alert is sent after successful completion of the job; this setting can be adjusted in the Job Details section (right-side pane)
- **Task Level Notifications** — a notification alert will be sent when the task is successfully completed; this notification setting can be customized at the task level

**Designing Effective Notification Strategies:**

- Multiple supporting destinations — Email, Microsoft Teams, PagerDuty, Slack, and Webhook
- Late Jobs — notifications can also be triggered in the case of late jobs, for duration threshold warning/timeout alerts

#### A8. Retry Policy

A **Retry Policy** determines when and how many times failed runs are retried. Jobs that fail are retried a number of times based on a configurable policy: you can specify a maximum number of attempts for a run and a minimal interval between retries (with options to retry only on specific timeouts).

### B. Job Schedules and Triggers – Overview

A **trigger** is a rule that automatically starts a job run based on a specific condition or schedule.

Common trigger types include:

- Time-based schedules
- Continuous (always-on) execution
- File arrival events
- Manual trigger
- Table Update

Triggers enable automation, so jobs can run without manual intervention.

#### B1. Types of Triggers

**1. Scheduled Trigger:**

- Automatically run jobs at set times or intervals, such as hourly or daily, using the UI
- You can schedule jobs using **cron expressions** for automated execution
- They help automate recurring jobs, ensuring jobs run consistently without manual intervention

The other trigger types available are **File Arrival**, **Continuous**, **Manual**, and **Table Update**.

#### B2. Table Update Trigger Configuration

Configuring a Table Update trigger involves four steps:

1. **Selecting trigger type** — select "Table update" as the trigger type
2. **Adding source tables**
3. **Defining triggering condition** — choose either:
   - *Any table updated* — triggers when the first monitored table changes
   - *All tables updated* — triggers only after all selected tables update
4. **Advanced functionality (optional)** — configure a minimum time between triggers and a wait time after the last change

This job does not have any failure notifications by default; consider adding email or webhook notifications to alert if the trigger evaluation fails.

## Demo — Automating workloads with Schedulers and Triggers

This demo adds a third ingestion task to the retail pipeline and configures a **file arrival trigger**.

**Adding a parameterized task:** a new notebook task, `ingesting_customers`, ingests a customer table. Unlike the previous demo's tasks, its notebook reads its target catalog and schema from **widgets** rather than hardcoding them, so it needs **task parameters** (`catalog` and `schema`) configured with the appropriate values before it can run.

**Trigger types available on a job:**

- **None** — the job only runs when triggered manually ("Run now")
- **Scheduled** — runs on a recurring schedule (hourly, daily, weekly, or a custom cron expression under "Advanced")
- **Continuous** — the job runs continuously
- **File arrival** — the job runs automatically whenever a new file lands in a specified storage location

**Configuring a file arrival trigger:**

1. Provide the storage location path to watch (a Unity Catalog volume, in this case).
2. Use **Test trigger** before saving, to confirm the path is reachable.
3. Save the trigger — the job then evaluates the location periodically for new files.

A useful caveat about file arrival triggers: they detect a new file by its arrival, not by its content — if a file with the **same name** is dropped into the same location again, the trigger does not fire a second time, since the trigger can't distinguish between the original file and the "new" one of the same name.

---

## Module 5: Conditional and Iterative Tasks

Lakeflow Jobs supports intelligent workflows that can make decisions and adapt their behavior based on runtime conditions. These aren't just linear sequences of tasks — they're dynamic workflows that can branch, loop, and make intelligent decisions based on data and processing results, transforming workflows from simple automation into intelligent data processing systems. Three advanced task types enable sophisticated workflow patterns:

- **Run-if Conditional Task Dependencies**
- **If/Else Tasks**
- **For Each Tasks**

### B. Run if Conditional Task Dependencies

Run-if conditional dependencies provide fine-grained control over task execution based on the outcomes of upstream tasks. You can define specific conditions that must be met for a task to run.

#### B1. Available Dependency Conditions

Control task execution based on outcomes of upstream tasks. Supports a variety of dependency conditions, configured via **"Run if dependencies"**:

- **All succeeded** — all dependencies have executed and succeeded
- **At least one succeeded** — at least one dependency has succeeded
- **None failed** — none of the dependencies failed and at least one was executed
- **All done** — all dependencies have been completed
- **At least one failed** — at least one dependency failed
- **All failed** — all dependencies have failed

*Example — At Least One Succeeded:* even if Task-3 fails, Task-4 still runs.

```mermaid
flowchart LR
    T1[Task-1] --> T2[Task-2]
    T1 --> T3["Task-3 ❌ Failed"]
    T2 --> T4["Task-4<br/>Run if: At least one succeeded"]
    T3 -. still runs .-> T4
```

#### B2. Understanding Visual Representation of Conditional Dependencies

The visual representation of conditional dependencies in the job DAG provides immediate understanding of workflow logic:

- **Dependency Visualization** — different line styles and colors indicate different dependency types, making complex logic easy to understand at a glance
- **Troubleshooting Benefits** — when failures occur, the visual representation immediately shows which tasks were affected and which could continue
- **Team Communication** — visual workflows serve as living documentation that both technical and business stakeholders can understand

#### B3. Execution Flow Diagram

The execution flow diagram illustrates how conditional dependencies work in practice:

1. **Job Initialization** — the first three tasks are executed
2. **Waiting for all tasks to complete** (All succeeded)
3. **Dependent Task Started**

### C. If Else Task

If/Else tasks enable direct implementation of business logic within your workflows, moving beyond simple success/failure conditions to data-driven decision making.

**If/Else Conditional Tasks:**

- Adds boolean conditional logic to your workflow based on task results
- Allows branching based on specific conditions, such as data quality checks and record counts
- Uses boolean operators: `==`, `!=`, `>`, `>=`, `<`, `<=`

```mermaid
flowchart LR
    A[checking_for_duplicates] -->|True| B[dropping_duplicate_records]
    A -->|False| C["transforming_customers_sales<br/>(If none failed)"]
    B --> C
```

### D. For Each Task

For Each tasks enable powerful iterative processing patterns that maintain the benefits of visual workflow management while handling repetitive operations efficiently.

- **For Each** loops over an input array and runs the same nested task per item, passing it as `{{ input }}`
- Iterations can run in parallel with configurable concurrency to speed up execution
- Downstream dependencies attach to the For Each container, not to the nested task

```mermaid
flowchart LR
    IA["Input Array<br/>[&quot;A&quot;, &quot;B&quot;, &quot;C&quot;]"] --> FE

    subgraph FE["For Each Task"]
        direction TB
        NA[Nested Task A]
        NB[Nested Task B]
        NC[Nested Task C]
    end

    FE --> DS[Downstream Task]
```

#### D1. For Each Task — Implementation

Implementing For Each tasks requires understanding two distinct components: the **For Each Task** (the top-level container task that manages the loop) and the **Nested Task**.

Example configuration:

- Task name: `customers_orders_state_wise_report_iterator`
- Type: **For each**
- Inputs: `["CA", "NY", "VA"]`
- Depends on: `customers_orders_report`
- Run if dependencies: All succeeded

## Demo — Building Dynamic Workloads with Advanced Tasks

This demo extends the retail pipeline with two joining tasks, an if/else branch, and a for-each loop.

**Joining tasks:** two notebook tasks join the previously ingested bronze tables — `customer_sales_summary` joins customer and sales data into a `customer_sales_silver` table (depending on the ingestion tasks for customers and sales, with the "all succeeded" run-if condition), and `customer_order_report` joins customer and order data into `customer_order_silver` (depending on the ingestion tasks for customers and orders, same condition).

**Detecting duplicates and setting a task value:** while building `customer_sales_silver`, the notebook checks for duplicate rows and stores the boolean result as a **task value** with the key `has_duplicates`, so downstream tasks can branch on it.

**If/Else task — `checking_for_duplicates`:** references the upstream task value directly, using an expression along the lines of `{{tasks.customer_sales_summary.values.has_duplicates}}` compared against `true`. This produces two branches:

- **True branch — `dropping_duplicate_records`** (notebook task): drops the duplicate rows and overwrites `customer_sales_silver`.
- **False branch — `transforming_customer_sales_table`** (notebook task, the "else" task): cleans columns, derives an order year and order month from the order date, computes an average price per unit, and saves the result as `customer_sales_gold`. Its dependency is set to **both** `checking_for_duplicates` and `dropping_duplicate_records`, with the run-if condition **"None failed"** rather than "all succeeded" — because when duplicates *are* found, `dropping_duplicate_records` must succeed and `checking_for_duplicates` itself is what evaluated true, while when no duplicates are found `dropping_duplicate_records` is skipped rather than run; "none failed" tolerates a skipped task in a way "all succeeded" would not.

**For Each task — statewide reports:** rather than one report task, a **For Each** task (`customers_order_statewide_iterator`, depending on `customer_order_report`) iterates over the input array `["CA", "NY", "VA"]`. Its nested task (`report`) reads the state passed in as a parameter, filters `customer_order_silver` by that state, and saves a per-state table (e.g. `customers_orders_CA_silver`). Concurrency can be set to control how many states run in parallel — left at the default of 1, the states run one at a time rather than simultaneously, which is gentler on cluster load.

---

## Module 6: Handling Task Failures and Monitoring Jobs Performance

In this lecture, you learn how to recover from task failures and monitor Lakeflow Jobs performance — how **Repair and Rerun** supports efficient recovery from unsuccessful job runs, and how system tables and Spark UI details help you monitor jobs performance.

### A. Handling Task Failures

#### A1. Repair and Rerun

Failure handling isn't just about restarting tasks — it's about building resilient systems that can recover efficiently and maintain data consistency even when components fail.

- The **Repair** feature allows you to re-run and override task parameters
- It reduces the time and resources required to recover from unsuccessful job runs
- In case of task failure, you can modify the task and run again, or modify the parameters and run again

#### A2–A3. Repair Run

Repair Run allows you to run only failed tasks, saving you time and money by only re-running the necessary tasks instead of the entire job. After re-running the task, the final job reflects the successful re-run alongside the originally succeeded tasks.

### B. Monitoring Jobs Performance

Monitoring performance is also about building resilient systems that can recover efficiently and maintain data consistency. Databricks offers two main avenues:

**System Tables** (`system.lakeflow`):

- `system.lakeflow` is a built-in, read-only catalog that logs all job activity across workspaces in the region
- **Timeline tables** slice long runs hourly using `period_start_time` and `period_end_time`, enabling reliable duration, concurrency, and SLA analytics

Key tables:

| Table | Description |
|---|---|
| `jobs` | Job basic info |
| `job_tasks` | Task basic definitions |
| `job_run_timeline` | Each job run over time |
| `job_task_run_timeline` | Each task run over time |
| `pipelines` | Pipelines basic info |

**Spark UI** — helps identify bottlenecks by showing task timing, overlaps, planning time, and execution time for optimization.

## Demo — Monitoring and Repairing Task

This demo adds the final two tasks to the retail pipeline and walks through recovering from a failed run.

**Deliberate failure, for demonstration purposes:** a transformation task references a column as `customer` when the actual column name is `customer_name`, so the run is expected to fail — this is used to show the repair workflow. When a task is known ahead of time to be a one-off test of a failure path, it's worth setting **Retries** to none, since there's no point retrying a run that will fail for the same reason each time.

**Repairing a failed run:**

- Fix the underlying issue (in this case, the wrong column name) in the notebook itself — a run only replays the code snapshot it was given, so editing from inside a completed/failed run isn't possible; the fix has to go into the source notebook, after which the run is repaired.
- From the failed run, use **Repair task** (optionally re-confirming performance-optimized settings and parameters) and then **Repair run** — a repaired run keeps a history of attempts (e.g. "2 attempts"), and only the failed task(s) are re-executed, not the whole job.
- A job can also be run at the level of a **single task** rather than the whole job, as long as that task's dependencies have already completed successfully in a prior run — useful when only the newest task in a pipeline needs testing.

**Dashboard task:** Lakeflow Jobs supports a dashboard task type. A dashboard can be built from the pipeline's gold tables (in this case, a customer sales table and a state-wise customer orders table), then attached to the job as a **Dashboard** task with its own warehouse and dependencies, so the dashboard is automatically refreshed with fresh data every time the job runs — handy for keeping a report current for business stakeholders.

**System tables for monitoring:** Databricks keeps a `system` catalog that automatically stores metadata for all workspace activity. Under `system.lakeflow`, tables such as `pipelines`, `jobs`, `job_tasks`, `job_task_run_timeline`, and `job_run_timeline` can be queried directly — for example, filtering `job_run_timeline` by job name returns fields like workspace ID, job name, start time, period, and run state, useful for building custom monitoring or auditing on top of job history.

**The finished retail pipeline**, assembled progressively across the course demos:

```mermaid
flowchart TB
    IO[ingesting_orders] --> COR[customer_order_report]
    IC[ingesting_customers] --> COR
    IC --> CSS[customer_sales_summary]
    IS[ingesting_sales] --> CSS

    CSS --> CFD{checking_for_duplicates}
    CFD -->|True| DDR[dropping_duplicate_records]
    CFD -->|False| TCS[transforming_customer_sales_table]
    DDR --> TCS

    COR --> FE["customer_orders_statewide_iterator<br/>(For Each: CA, NY, VA)"]
    FE --> TCO[transforming_customers_order_statewide_table]

    TCS --> RD[refreshing_dashboard]
    TCO --> RD
```

---

## Module 7: Lakeflow Jobs in Production and Best Practices

In this lecture, you learn how to run Lakeflow Jobs in production using appropriate compute, pricing, modular design, Git integration, and operational best practices.

### A. Common Best Practices

Moving from development to production requires understanding how to design, deploy, and operate Lakeflow Jobs at enterprise scale with appropriate governance, security, and operational practices — spanning **Compute**, **Modular Design**, and **Git**.

#### A1. Selecting Compute

| Option | Notes |
|---|---|
| **Interactive Clusters** | Best for ad-hoc analysis, data exploration, or development — but not production. Costly for job runs, limited scalability, and availability can be an issue because of parallel usage |
| **Job Clusters** | Cheaper as they terminate when the job ends, reducing resource usage and costs. Subject to start-up latency and cloud provider start-up time, plus a maintenance burden |
| **Serverless Compute** | **Simplicity** — you no longer need to choose the VM type; customers do not need dedicated skilled DevOps staff. **High efficiency** — Photon turned on by default. **Faster startup** — VMs run in the Databricks account, with enough nodes kept available based on historical data and ML. **Reliability** — shielded from cloud disruptions |

**Pricing structure:** operational cost (incurred at the organization level) includes time spent on deploying, automating, and maintaining infrastructure, plus time spent managing cost, efficiency, and utilization. Serverless simplifies billing by folding infrastructure and operational costs into a single DBU price.

### B. Modular Design

Implementing architecture patterns that support maintainability, reusability, and team collaboration.

#### B1. Modular Design in Databricks Lakeflow Jobs

**Modular orchestration** in jobs enables you to break down complex DAGs into smaller, manageable components: instead of one large monolithic job, a **Parent Job** triggers multiple **Child Jobs** (using the **Run Job** task type) — each child job can itself be a complete DAG of tasks (notebooks, Python scripts, SQL, dbt, control-flow tasks like If/Else and For Each, dashboards, and more).

```mermaid
flowchart TB
    subgraph Parent["Parent Job (Run Job tasks)"]
        direction LR
        RJ1["Run Job:<br/>Child Job 1"] --> RJ2["Run Job:<br/>Child Job 2"] --> RJ3["Run Job:<br/>Child Job 3"]
    end

    RJ1 -.-> CJ1["Child Job 1<br/>(own DAG of tasks)"]
    RJ2 -.-> CJ2["Child Job 2<br/>(own DAG of tasks)"]
    RJ3 -.-> CJ3["Child Job 3<br/>(own DAG of tasks)"]
```

### C. Jobs and Git

Jobs supports execution of notebooks from Git.

| Benefit | Description |
|---|---|
| **Prevent unintentional changes** | Prevents unintentional changes to your production job, for example when another user makes local edits in a 'Prod' repo or switches branches |
| **Single source of truth** | Simplifies the job definition process by having a single source of truth |
| **CI/CD deployment** | Makes deployment easy for notebooks through CI/CD |
| **Git platform support** | Users can connect with various Git platforms, as Databricks supports GitHub, GitLab, AWS CodeCommit, and other Git providers |

**Setting up a Git-based task (two steps):**

1. **Create task with Git provider as Source** — create tasks with Git provider as the source, specifying the repository, branch/tag, and authentication credentials
2. **Configure path to main notebook under repository root** — configure the path to your main notebook under the repository root, ensuring the job can locate and execute the correct entry point for your workflow

### D. Best Practices

| Category | Practices |
|---|---|
| **Compute & Cost Optimization** | Use job or serverless clusters in production; avoid interactive clusters for production workloads; enable Photon for faster and cheaper execution; reuse clusters to reduce startup time and cost. *Focus: efficient production compute with lower startup overhead and cost.* |
| **Orchestration & Modularity** | Break complex pipelines into modular jobs/run jobs; use multi-task jobs for parallel and scalable execution; apply conditional logic using Run If, If/Else, For Each task; limit jobs to manageable task counts for maintainability (limited to 1000 tasks). *Focus: modular design that stays maintainable as workflows scale.* |
| **Monitoring & Governance** | Use service principals for job ownership and data access; configure alerts for failures, delays, and completions; leverage Repair & Run for reducing cost on re-processing; parameterize tasks for reusability and flexibility. *Focus: reliable ownership, alerting, recovery, and reusable execution patterns.* |

---

## Course Summary

By completing this course, you should be able to:

- Understand the role of Lakeflow Jobs within the Databricks ecosystem as a unified orchestration platform for data, analytics, and AI workloads
- Design and implement data workloads using Directed Acyclic Graphs (DAGs), demonstrating the relationship between jobs, tasks, and dependencies
- Configure various job scheduling options including manual, scheduled, file arrival, and continuous triggers to automate workflow execution
- Implement advanced workflow features such as conditional task execution, run-if dependencies, and repair runs to create robust, fault-tolerant data pipelines
- Apply best practices for production workloads, including selecting appropriate compute options, implementing modular orchestration, and utilizing proper error handling techniques
