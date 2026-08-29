
<style>
/*
databricks red #FF3621
databricks grey #1B3139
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
  margin: 0 auto;
  overflow-x: auto;
  white-space: nowrap;
}

pre {
  display: block;
  width: fit-content;
  max-width: 100%;
  margin: 0 auto;
  overflow-x: auto;
}

pre code {
  white-space: pre;
}

.hljs-keyword,
.hljs-built_in {
  color: #FF3621;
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


# Data Ingestion with Lakeflow Connect

Notes for the **Databricks Academy** course *Data Ingestion with Lakeflow Connect*, part of the Data Engineer Learning Plan. Organized by module, following the course syllabus. The final quiz is excluded. Video demo lessons are excluded by default, except where a transcript was provided — those appear as their own "Demo" section.

---

## Module 1 — Data Engineering in Databricks

### 1.1 The Lakehouse Foundation

The course opens by grounding data ingestion in the broader **Lakehouse architecture**: a single platform that unifies data engineering, analytics, and AI on top of open data formats, avoiding the classic split between a cheap-but-unreliable data lake and an expensive-but-rigid data warehouse.

### 1.2 Delta Lake

**Delta Lake** is the open-source storage layer underneath every table in this course. Key properties emphasized:

- **ACID transactions** on top of cloud object storage (S3, ADLS, GCS)
- **Schema enforcement** — rejects writes that don't match table schema — and **schema evolution** when explicitly allowed
- **Time travel** — query or roll back to a previous table version
- Unified format for **both batch and streaming** reads/writes

### 1.3 Unity Catalog

**Unity Catalog** is the governance layer used throughout the course to organize and secure ingested data:

- Three-level namespace: `catalog.schema.table`
- Centralized permissions (grant/revoke) across tables, files, and other data assets
- Data lineage: shows how tables were derived from ingested source data
- Single place to discover and audit data assets across the workspace

### 1.4 The Medallion Architecture

The course's ingestion patterns are all framed around the **Medallion Architecture**, which recurs in every later module:

| Layer | Purpose | Typical Data Ingestion Course Action |
|---|---|---|
| **Bronze** | Raw, unprocessed data, as close to the source as possible | Lakeflow Connect ingestion lands here first |
| **Silver** | Cleaned, validated, conformed data | Rescued/malformed data handled, types cast, duplicates removed |
| **Gold** | Curated, business-level, aggregated data | Ready for BI/reporting (outside scope of this course) |

Landing everything into Bronze first — even messy or malformed records — is emphasized as a best practice, since it preserves the raw source of truth and lets cleaning happen downstream in Silver.

---

## Demo — Exploring the Lab Environment


A guided tour of the Databricks Academy lab environment: where data lives, and where the course will be writing data, before diving into actual ingestion techniques.

- **Start compute:** select classic compute and click **Connect** at the top; the lab-user cluster starts automatically (may take a few minutes).
- **Run the classroom setup script** (first cell in the notebook) to provision the lab environment — creates a personal schema, sample data, and helper variables.
- Turning on **tabs** in the notebook UI keeps notebook navigation in the same browser tab instead of opening a new one each time.

### Catalog & Schema Structure

- The `db_academy` catalog holds each student's personal schema, named after their lab-user/cluster (e.g. `lab_user_1234`).
- The SQL system variable **`da.schema_name`** dynamically resolves to your own schema — used throughout the course instead of hardcoding a schema name.
- **`SET CATALOG`** / **`SET SCHEMA identifier(da.schema_name)`** set a default catalog/schema for the session, so the full 3-level name (`catalog.schema.object`) doesn't need to be typed on every statement.
- Useful discovery commands: `SHOW SCHEMAS IN db_academy`, `DESCRIBE SCHEMA EXTENDED identifier(da.schema_name)`, `DESCRIBE TABLE EXTENDED <table>` — once the default catalog/schema is set, these work with just the object name.

### Volumes

- **Volumes** store non-tabular data (CSV, JSON, Parquet, etc.) — this is where the raw files ingested throughout the course come from.
- The course's source data lives in a separate catalog, `db_academy_ecommerce`, schema `v01`, inside a volume called `raw`.
- `DESCRIBE VOLUME db_academy_ecommerce.v01.raw` shows the volume's cloud storage location, owner, and type — a **managed volume** backed by Delta Sharing / Databricks Marketplace data in this course.
- `LIST '/Volumes/db_academy_ecommerce/v01/raw/<directory>'` lists the files inside a volume directory (equivalent to browsing it in the Catalog Explorer UI, where clicking a folder's ⌄ arrow copies its `/Volumes/...` path automatically).

This lesson is a setup/orientation walkthrough — the actual ingestion techniques (`CREATE TABLE AS`, `COPY INTO`, Auto Loader) it previews are covered starting in Module 2.

---

## Module 2 — Data Ingestion from Cloud Storage

### 2.1 Lakeflow Connect Connector Types

Databricks organizes ingestion sources into three broad connector categories:

| Connector Type | Description | Example Sources |
|---|---|---|
| **Upload Files** | Manual, ad hoc upload of local files directly into a Databricks volume/table | CSV, Excel files from a laptop |
| **Standard Connectors** | Ingest files sitting in cloud object storage | Cloud Storage (S3 / ADLS / GCS), Kafka |
| **Managed Connectors** | Fully managed, no-code pipelines for enterprise systems | SaaS apps (Salesforce, Workday), databases (SQL Server, PostgreSQL) |

### 2.2 Ingestion Methods for Cloud Storage

Three main techniques were covered for getting files out of cloud object storage and into Delta tables:

**Batch — `CREATE TABLE AS SELECT` (CTAS)**

```sql
CREATE TABLE bronze_table AS
SELECT * FROM read_files(
  '/Volumes/catalog/schema/volume/path/',
  format => 'csv'
);
```

One-time load; re-running requires a full table recreation/overwrite. Good for a first-time historical load.

**Incremental Batch — `COPY INTO`**

```sql
COPY INTO bronze_table
FROM '/Volumes/catalog/schema/volume/path/'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true');
```

Idempotent and incremental: `COPY INTO` keeps track of which files it has already loaded and only ingests new files on each run — well suited for scheduled/repeated batch jobs.

**Streaming — Auto Loader**

```sql
CREATE OR REFRESH STREAMING TABLE bronze_table AS
SELECT * FROM STREAM read_files(
  '/Volumes/catalog/schema/volume/path/',
  format => 'csv'
);
```

Auto Loader incrementally and efficiently discovers new files as they arrive (using cloud-native file notification or directory listing) and processes them exactly once — the recommended approach for continuously arriving data.

| Method | Trigger | Re-run behavior | Best for |
|---|---|---|---|
| CREATE TABLE AS | Manual/one-off | Overwrites | Historical, one-time loads |
| COPY INTO | Scheduled job | Only new files | Periodic batch |
| Auto Loader (Streaming Table) | Continuous/triggered | Exactly-once, incremental | Streaming or frequent micro-batches |

---

## Demo — Data Ingestion with CREATE TABLE AS and COPY INTO


A hands-on walkthrough of both batch ingestion methods introduced in Module 2, using the same set of raw Parquet files (`db_academy_ecommerce.v01.raw.users_historical` — 4 Parquet files, ~250k rows total, columns `user_id`, `user_first_touch_timestamp` (Unix timestamp, BIGINT), `email`).

### Previewing raw files before ingesting

Before creating any table, query the files directly by path to inspect the raw data without writing anything:

```sql
SELECT * FROM parquet.`/Volumes/db_academy_ecommerce/v01/raw/users_historical/`;
```

### Batch ingestion with CREATE TABLE AS (`read_files`)

- `read_files()` is a table-valued function that reads files from a cloud storage location (Parquet, JSON, CSV, XML, text, binary, Avro, ORC) directly in tabular form — its `options` argument accepts format-specific settings (e.g. delimiter/header for CSV, schema hints for JSON).
- Typical development flow: first `SELECT * FROM read_files(path, format => 'parquet') LIMIT n` to preview and validate the read before committing to a table.
- `read_files()` automatically adds a **`_rescued_data`** column to capture anything that doesn't match the inferred/target schema — with clean Parquet input, this column is `NULL` for every row.
- Once the preview looks right, materialize it as a table:

```sql
DROP TABLE IF EXISTS historical_users_bronze_ctas_rf;

CREATE TABLE historical_users_bronze_ctas_rf AS
SELECT * FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/users_historical/',
  format => 'parquet'
);
```

- **Important behavior:** every time this `CREATE TABLE AS` statement runs, it re-reads *all* files at that location — it's a full batch read each run, not incremental.
- **Python equivalent**, for the same load:

```python
df = spark.read.format("parquet").load("/Volumes/db_academy_ecommerce/v01/raw/users_historical/")
df.write.mode("overwrite").saveAsTable(f"{catalog}.{schema}.historical_users_bronze_python")
spark.table(f"{catalog}.{schema}.historical_users_bronze_python").display()
```

### Managed vs. external tables

`DESCRIBE TABLE EXTENDED <table>` surfaces, among other things, whether a table is **managed** or **external**:

| | Managed table | External table |
|---|---|---|
| What Unity Catalog controls | Both data **and** metadata | Metadata only — data lives at a location you point to |
| Storage | Databricks-managed cloud storage location | Any cloud storage location you specify |
| `DROP TABLE` behavior | Deletes metadata **and** the underlying data | Deletes only the metadata; the underlying files remain |
| When to use | Databricks' recommended default — gets built-in Unity Catalog optimizations | Useful for sharing data across other platforms/tools alongside Databricks |

External tables aren't available in this lab environment, but the walkthrough explains the distinction since it's a common real-world design decision.

### Incremental ingestion with COPY INTO

- Unlike `CREATE TABLE AS`, `COPY INTO` only loads files it hasn't already loaded into the target table — re-running it with no new files does nothing.
- Demonstrated failure mode: creating an empty target table with only 2 of the 3 real source columns (`user_id STRING`, `user_first_touch_timestamp BIGINT` — omitting `email`), then running `COPY INTO` against files that actually have 3 columns, produces a **schema mismatch error** (Databricks' assistant suggested the fix automatically in the lesson).
- Fix: add `COPY_OPTIONS ('mergeSchema' = 'true')` so `COPY INTO` evolves the target table's schema (adds the missing `email` column) instead of failing:

```sql
DROP TABLE IF EXISTS historical_users_bronze_ci;

CREATE TABLE historical_users_bronze_ci (
  user_id STRING,
  user_first_touch_timestamp BIGINT
);

COPY INTO historical_users_bronze_ci
FROM '/Volumes/db_academy_ecommerce/v01/raw/users_historical/'
FILEFORMAT = PARQUET
COPY_OPTIONS ('mergeSchema' = 'true');
```

- After the fix, the load succeeds and pulls in all ~250k rows across the 4 Parquet files, including the new `email` column.
- Whether to allow schema evolution (`mergeSchema`) is a team/design decision — depends on whether unexpected new columns in the source should silently flow into the target table or be treated as an error to investigate.

---

## Demo — Create Streaming Tables with SQL using Auto Loader


Builds a **streaming table** with SQL + Auto Loader for incremental ingestion — the recommended modern alternative to `COPY INTO` for incremental loads from cloud object storage.

### Setup notes

- This demo needs a **serverless SQL warehouse** attached (not just classic compute) to run `CREATE STREAMING TABLE` in SQL — classic compute is only used first, to run a Python setup script that stages the demo's CSV files (Python isn't available on a SQL warehouse).
- A serverless SQL warehouse times out automatically after ~15 minutes of inactivity.

### Creating the streaming table

```sql
CREATE OR REFRESH STREAMING TABLE sql_csv_autoloader
SCHEDULE EVERY 1 WEEK AS
SELECT * FROM STREAM read_files(
  '/Volumes/db_academy/<lab_user_schema>/csv_autoloader_source/',
  format => 'csv'
);
```

- The two things that differ from a batch `read_files` query: the **`STREAM`** keyword (streaming read instead of batch) and **`CREATE OR REFRESH STREAMING TABLE ... SCHEDULE EVERY <n> <unit>`** wrapping it.
- Behind the scenes this provisions a **Databricks (Lakeflow) declarative pipeline** that tracks checkpoints — which files have already been read — so re-running only ever ingests new files, never the whole location again.
- In Catalog Explorer, a streaming table shows a distinct icon from a regular table/view.
- `REFRESH STREAMING TABLE sql_csv_autoloader` triggers an incremental refresh on demand instead of waiting for the schedule — it checks the source location, finds files not yet ingested, and appends only those rows.

### Inspecting what happened

- `DESCRIBE TABLE EXTENDED sql_csv_autoloader` — shows it's a **managed streaming table**, its Delta location, owner, the exact `CREATE` statement that built it, its refresh schedule, and the linked Lakeflow declarative pipeline (openable in the browser).
- `DESCRIBE HISTORY sql_csv_autoloader` — each ingestion shows up as its own version: version 0 is the initial `CREATE`, an internal pipeline-setup version follows, then each `REFRESH` appears as an **append** operation, with `numOutputRows` in the operation metrics matching exactly the row count of the new file(s) picked up — confirming only new data was read, not the whole volume.

### Python equivalent (Auto Loader / `cloud_files`)

Auto Loader is also usable from a Python notebook (needs classic compute, not a SQL warehouse):

```python
checkpoint_path = f"/Volumes/db_academy/{schema}/autoloader_files/"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("delimiter", "|")
      .option("cloudFiles.schemaLocation", checkpoint_path)
      .load("/Volumes/db_academy/<schema>/csv_files_autoloader_source/"))

(df.writeStream
   .option("checkpointLocation", checkpoint_path)
   .trigger(once=True)
   .toTable("python_csv_autoloader"))
```

- `cloudFiles.schemaLocation` / `checkpointLocation` point to a volume where Auto Loader stores schema info and file-tracking checkpoints — required so it knows what's already been read.
- `.trigger(once=True)` runs one incremental batch and stops (rather than running continuously) — used here for a controlled, on-demand demo run.
- Same behavior as the SQL version: first run ingests all rows in the source, a second run (after a new file is dropped into the volume) appends only the new file's rows — confirmed the same way, via `DESCRIBE HISTORY` and the operation metrics.

This lesson is an entry-level introduction — deeper Auto Loader material (continuous triggers, advanced schema evolution, etc.) is out of scope for this course.

---

## Module 3 — Appending Metadata Columns on Ingest

When ingesting files, Databricks lets you capture file-level metadata directly alongside the data using the `_metadata` column, which is available automatically with `read_files()` / Auto Loader.

Commonly used sub-fields:

- **`_metadata.file_name`** — the source file name each row came from
- **`_metadata.file_path`** — full path of the source file
- **`_metadata.file_modification_time`** — last-modified timestamp of the source file
- **`_metadata.file_size`** — size in bytes of the source file

```sql
CREATE OR REFRESH STREAMING TABLE bronze_orders AS
SELECT
  *,
  _metadata.file_name AS source_file,
  _metadata.file_modification_time AS ingestion_file_time
FROM STREAM read_files(
  '/Volumes/catalog/schema/volume/orders/',
  format => 'csv'
);
```

**Why it matters:** capturing this metadata in Bronze gives full lineage/traceability back to the exact source file for every row — useful for debugging bad data, auditing, and reprocessing a single problem file without touching the rest of the table.

---

## Demo — Adding Metadata Columns During Ingestion


Extends the CTAS ingestion pattern from earlier demos with column transformations and `_metadata` fields added at Bronze-layer ingestion time, using the same source (`db_academy_ecommerce.v01.raw.users_historical` Parquet files).

### Converting a Unix timestamp to a date column

The source data's `user_first_touch_timestamp` is a Unix timestamp in microseconds. Converting it while ingesting into Bronze (rather than waiting until Silver) is a valid, common choice:

```sql
SELECT
  *,
  CAST(from_unixtime(user_first_touch_timestamp / 1000000) AS DATE) AS first_touch_date
FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/users_historical/',
  format => 'parquet'
)
LIMIT 10;
```

- `from_unixtime()` expects seconds, so microseconds are divided by 1,000,000 first.
- Cast to `DATE` (or `TIMESTAMP`, if time-of-day precision is wanted) as appropriate.

### Adding `_metadata` and ingestion-time columns

```sql
SELECT
  *,
  CAST(from_unixtime(user_first_touch_timestamp / 1000000) AS DATE) AS first_touch_date,
  _metadata.file_modification_time AS file_modification_time,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingestion_timestamp
FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/users_historical/',
  format => 'parquet'
)
LIMIT 10;
```

- **`_metadata.file_modification_time`** — last-modified time of the source file.
- **`_metadata.file_name`** — the file each row came from (aliased here to `source_file`).
- **`current_timestamp()`** — wall-clock time the row was ingested (i.e. when the query ran).
- The full list of supported `_metadata` fields is documented under "metadata column" in the Databricks docs — this demo only used `file_modification_time` and `file_name`.

Materializing this as the actual Bronze table:

```sql
DROP TABLE IF EXISTS historical_users_bronze;

CREATE TABLE historical_users_bronze AS
SELECT
  *,
  CAST(from_unixtime(user_first_touch_timestamp / 1000000) AS DATE) AS first_touch_date,
  _metadata.file_modification_time AS file_modification_time,
  _metadata.file_name AS source_file,
  current_timestamp() AS ingestion_timestamp
FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/users_historical/',
  format => 'parquet'
);
```

### Why this is useful

With `source_file` captured, you can answer questions like "how many rows came from each source file" directly:

```sql
SELECT source_file, COUNT(*) AS row_count
FROM historical_users_bronze
GROUP BY source_file
ORDER BY row_count DESC;
```

Useful for debugging bad loads, auditing, and traceability back to a specific file — same rationale as Module 3, applied here with a concrete worked example.

### Python equivalent

```python
from pyspark.sql.functions import from_unixtime, col, current_timestamp

df = (spark.read.format("parquet")
      .load("/Volumes/db_academy_ecommerce/v01/raw/users_historical/")
      .withColumn("first_touch_date", from_unixtime(col("user_first_touch_timestamp") / 1000000).cast("date"))
      .withColumn("file_modification_time", col("_metadata.file_modification_time"))
      .withColumn("source_file", col("_metadata.file_name"))
      .withColumn("ingestion_timestamp", current_timestamp()))

df.write.mode("overwrite").saveAsTable("db_academy.<schema>.historical_users_bronze_python_metadata")
```

---

## Module 4 — Working with the Rescued Data Column

### 4.1 What Is Rescued Data?

When a record doesn't match the expected schema — extra columns, wrong types, malformed values — Databricks doesn't fail the whole ingest. Instead, with schema evolution / rescue mode enabled, the mismatched parts of that record are captured in a special column:

- **`_rescued_data`** — a JSON-formatted string holding any column(s) that couldn't be parsed/matched against the target schema, plus the source file path.

### 4.2 Why It's Used

- Keeps ingestion **fault-tolerant**: one bad row doesn't stop or fail the pipeline
- Nothing is silently dropped — mismatched data is preserved for later inspection
- Downstream, the `_rescued_data` column can be parsed (e.g. with `from_json`) to recover or fix problem rows

```sql
CREATE OR REFRESH STREAMING TABLE bronze_customers AS
SELECT *
FROM STREAM read_files(
  '/Volumes/catalog/schema/volume/customers/',
  format => 'csv',
  rescuedDataColumn => '_rescued_data'
);
```

A typical follow-up pattern is to query the Bronze table filtering `WHERE _rescued_data IS NOT NULL` to review and triage the malformed rows before they reach Silver.

---

## Demo — Handling CSV Ingestion with the Rescued Data Column

Ingests CSV files with `read_files()`, then focuses on how the rescued-data column behaves with malformed or inconsistent CSV input (source: `db_academy_ecommerce.v01.raw.sales_csv`, 4 pipe-delimited files).

### Querying files by path vs. `read_files()`

- Querying by path (`` SELECT * FROM csv.`/Volumes/.../sales_csv/` ``) uses default CSV options (comma delimiter, no header) — with a pipe-delimited file this reads everything into a single column, which isn't useful.
- `read_files()` needs the right options to parse the file correctly:

```sql
SELECT * FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/sales_csv/',
  format => 'csv',
  sep => '|',
  header => true
);
```

- With the right `sep` and `header` options, columns come in cleanly and the schema is inferred automatically (e.g. `order_id` as INT, `email` as STRING, a timestamp as BIGINT). One column (`items`) is an array of objects — handled in the JSON-flattening demo.
- As with Parquet/JSON, `read_files()` adds the `_rescued_data` column automatically.

Materializing the Bronze table with metadata columns (same CTAS pattern as earlier demos):

```sql
DROP TABLE IF EXISTS sales_bronze;

CREATE TABLE sales_bronze AS
SELECT
  *,
  _metadata.file_modification_time AS file_modification_time,
  _metadata.file_name AS source_file
FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/sales_csv/',
  format => 'csv',
  sep => '|',
  header => true
);
```

`_rescued_data` is `NULL` for every row here since the source files are clean.

### Why defining a schema explicitly matters

- If no schema is given, `read_files()` scans files to infer one — this costs extra compute and isn't as efficient as declaring the schema up front.
- Declaring the schema explicitly also avoids type-inference surprises (see below) and speeds up parsing, since Databricks doesn't have to work out the types itself.

### Python equivalent

```python
df = (spark.read
      .option("header", "true")
      .option("sep", "|")
      .option("rescuedDataColumn", "_rescued_data")
      .csv("/Volumes/db_academy_ecommerce/v01/raw/sales_csv/"))
```

### Common CSV problems and how `_rescued_data` catches them

Working against a volume of deliberately "bad" CSV files (`csv_demo_files/`) to show failure modes:

**1. A column with an unexpected data type in some rows.** `malformed_example_1_data.csv` has a `transaction_timestamp` column that's numeric in most rows but contains `"AAA"` in one row.

- Reading it without a defined schema infers `transaction_timestamp` as STRING (since a non-numeric value was seen) — not the desired type.
- Defining an explicit schema (`order_id INT, email STRING, transaction_timestamp BIGINT`) forces the intended types. **Important:** when you define a schema explicitly, you must also pass `rescuedDataColumn` yourself — it's only added automatically when the schema is inferred:

```sql
SELECT * FROM read_files(
  '/Volumes/.../malformed_example_1_data.csv',
  format => 'csv',
  sep => '|',
  header => true,
  schema => 'order_id INT, email STRING, transaction_timestamp BIGINT',
  rescuedDataColumn => '_rescued_data'
);
```

- With the schema enforced, the bad row's `transaction_timestamp` becomes `NULL` in its typed column, and the actual `"AAA"` value (plus which file it came from) shows up inside `_rescued_data` as a JSON-formatted string — nothing is silently dropped.

**2. A missing column header.** `malformed_example_2_data.csv` has three pipe-delimited value columns but only two header names (`email`, `transaction_timestamp`) — the first column has no name.

- Reading it in with `header => true` puts the unnamed column's values into `_rescued_data` under the key `_c0` (Spark's default name for an unlabeled column), instead of losing that data.
- Fix: pull the value back out of the JSON in `_rescued_data` and cast it to the right type:

```sql
SELECT
  CAST(_rescued_data:_c0 AS BIGINT) AS order_id,
  *
FROM read_files(
  '/Volumes/.../malformed_example_2_data.csv',
  format => 'csv',
  sep => '|',
  header => true
);
```

- `_rescued_data:_c0` uses colon syntax to pull a key out of the JSON-formatted `_rescued_data` string (the same syntax used more generally for JSON columns in the next demo).

### Takeaway

`_rescued_data` exists specifically so schema mismatches don't silently drop or corrupt data — mismatched values are preserved (with their source file) for inspection, and can be cleaned up either in a later Bronze pass or when moving from Bronze to Silver, depending on team preference.

---

## Module 5 — Ingesting Semi-Structured Data (JSON)

Three approaches were compared for landing and working with JSON data in Databricks:

| Approach | How it works | Trade-off |
|---|---|---|
| **STRING** | Land the whole JSON payload as a single STRING column | Simplest ingestion, but no queryability until parsed later |
| **STRUCT** | Parse JSON into a strongly-typed nested STRUCT column at ingest time | Fast, type-safe queries, but requires a known/stable schema upfront |
| **VARIANT** | Store semi-structured JSON in Databricks' native flexible `VARIANT` type | Schema-flexible like STRING, but still queryable/indexable like STRUCT — best of both when schema is unknown or evolving |

### Key Functions

- **`schema_of_json()`** — infers a schema string from a sample JSON value, useful for defining a STRUCT when the shape is mostly stable
- **`from_json(col, schema)`** — parses a JSON string column into a STRUCT (or other type) using an explicit or inferred schema
- **`PARSE_JSON()` / `VARIANT` casting** — stores JSON natively as VARIANT without needing to declare a fixed schema up front

```sql
-- STRUCT approach: infer schema, then parse
SELECT schema_of_json(raw_json) FROM bronze_events LIMIT 1;

CREATE OR REPLACE TABLE silver_events AS
SELECT from_json(raw_json, 'struct<user_id:string,event_type:string,ts:timestamp>') AS payload
FROM bronze_events;

-- VARIANT approach: no schema needed up front
CREATE OR REFRESH STREAMING TABLE bronze_events_variant AS
SELECT
  *,
  PARSE_JSON(raw_json) AS payload_variant
FROM STREAM read_files('/Volumes/catalog/schema/volume/events/', format => 'json');
```

**Guidance from the lesson:** use STRUCT when the JSON schema is well known and stable (best performance, strict typing); use VARIANT when the schema is unknown, inconsistent across records, or likely to evolve.

---

## Demo — Ingesting JSON Files with Databricks

Ingests simulated Kafka event data delivered as JSON files (via Databricks Marketplace, `db_academy_ecommerce.v01.raw.events_kafka/`, 11 JSON files), then compares three ways to work with a JSON-formatted string column once it's landed.

### Landing the raw JSON

- Querying by path with `text.` (`` SELECT * FROM text.`/Volumes/.../events_kafka/` ``) is a quick way to preview the raw JSON formatting before parsing it.
- `read_files()` parses the JSON into six columns: `key`, `offset`, `partition`, `timestamp`, `topic`, `value`. `_rescued_data` is present but empty — the files are clean.
- `key` and `value` arrive **base64-encoded** (a binary-to-ASCII-string encoding), so a first Bronze table can just land the data as-is:

```sql
DROP TABLE IF EXISTS kafka_events_bronze_raw;

CREATE TABLE kafka_events_bronze_raw AS
SELECT * FROM read_files(
  '/Volumes/db_academy_ecommerce/v01/raw/events_kafka/',
  format => 'json'
);
```

### Decoding the base64 columns

`unbase64()` decodes a base64 string into BINARY; casting that BINARY to STRING gives back readable text:

```sql
SELECT
  key AS encoded_key,
  CAST(unbase64(key) AS STRING) AS decoded_key,
  value AS encoded_value,
  CAST(unbase64(value) AS STRING) AS decoded_value
FROM kafka_events_bronze_raw;
```

- `decoded_key` turns out to be a plain customer ID string.
- `decoded_value` is itself a **JSON-formatted string** — the actual event payload.

A second Bronze table with both columns decoded:

```sql
CREATE OR REPLACE TABLE kafka_events_bronze_decoded AS
SELECT
  CAST(unbase64(key) AS STRING) AS decoded_key,
  offset, partition, timestamp, topic,
  CAST(unbase64(value) AS STRING) AS decoded_value
FROM kafka_events_bronze_raw;
```

The `decoded_value` JSON payload has this shape: `device` (string), `ecommerce` (nested object), `event_name` (string), `event_previous_timestamp`/`event_timestamp` (integers), `geo` (nested object), `items` (array of objects), `traffic_source`, `user_first_touch_timestamp`, `user_id`.

### Method 1 — keep it as a STRING and extract with `:` syntax

Pull individual keys out of a JSON string using `column:key` syntax, without converting the column's type:

```sql
SELECT
  decoded_value,
  decoded_value:device AS device,
  decoded_value:traffic_source AS traffic_source,
  decoded_value:geo AS geo,
  decoded_value:items AS items
FROM kafka_events_bronze_decoded;
```

- Simple and flexible — works on any JSON shape without a defined schema, and you can nest deeper (e.g. `decoded_value:geo.city`) as needed.
- Trade-offs: no schema enforcement, less performant than a typed column, and gets unwieldy as you nest deeper or handle arrays.

### Method 2 — convert to a STRUCT with `schema_of_json()` + `from_json()`

More performant and schema-enforced, at the cost of flexibility (a payload that deviates from the declared schema causes errors):

```sql
-- 1. Get the schema of a sample JSON string
SELECT schema_of_json('<one decoded_value example>') AS schema;

-- 2. Apply that schema to convert the string column into a STRUCT
CREATE OR REPLACE TABLE kafka_events_bronze_struct AS
SELECT
  * EXCEPT (decoded_value),
  from_json(decoded_value, '<schema from step 1>') AS value
FROM kafka_events_bronze_decoded;
```

- Once `value` is a STRUCT, fields are accessed with plain dot notation: `value.device`, `value.geo.city`, `value.items`.
- `array_size(value.items)` counts elements in the `items` array — useful for sanity-checking before exploding it.

**Exploding an array into one row per element**, once it's a typed array (e.g. each customer's order items):

```sql
CREATE OR REPLACE TABLE bronze_exploded_array AS
SELECT
  decoded_key,
  explode(value.items) AS item
FROM kafka_events_bronze_struct;
```

- `explode()` returns one row per array element; rows where the array is `NULL` produce no output (use `explode_outer()` instead if you need a row preserved for null/empty arrays).

### Method 3 — convert to a VARIANT column with `parse_json()`

VARIANT (public preview as of 2025 Q2) is fully open, flexible across differing JSON shapes, and more performant than the STRING method — but requires a compatible serverless version (not serverless v1).

```sql
CREATE OR REPLACE TABLE kafka_events_bronze_variant AS
SELECT
  CAST(unbase64(key) AS STRING) AS decoded_key,
  offset, partition, timestamp, topic,
  parse_json(CAST(unbase64(value) AS STRING)) AS value
FROM kafka_events_bronze_raw;
```

- Field access uses `::` casting after the `:` path, e.g. `value:device::STRING`.
- Recommended when the JSON structure can vary between records and you still want strong performance.

### Choosing between the three

| Method | Enforcement | Performance | Flexibility |
|---|---|---|---|
| STRING + `:` extraction | None | Lowest | Highest — any shape, no schema needed |
| STRUCT (`from_json`) | Strict schema | High | Lower — payload must match the declared schema |
| VARIANT (`parse_json`) | Flexible/self-describing | High | High — combines performance with shape flexibility |

Which to use depends on data size, how consistent the JSON shape is across records, and downstream processing needs.

---

## Module 6 — Ingesting Enterprise Data Overview

### A. Why Enterprise Ingestion Is Different

Cloud storage ingestion (Modules 2–5) assumes files are already sitting in a volume. Enterprise data — SaaS applications and operational databases — requires a different approach since there's no file to read; Lakeflow Connect's **Managed Connectors** exist to solve this.

### B. Managed Connectors

Fully managed, largely no-code pipelines that connect directly to a source system's API/replication log and continuously sync data into Delta tables in Unity Catalog, without the user having to write custom extraction code.

Two broad categories of enterprise sources:

- **SaaS ingestion architecture** — connects to SaaS application APIs (e.g. Salesforce, Workday, ServiceNow) to pull business object data on a schedule or via CDC-style sync
- **Database ingestion architecture** — connects to operational databases (e.g. SQL Server, PostgreSQL, MySQL) typically via change data capture (CDC), replicating inserts/updates/deletes into Delta tables incrementally

### C. Partner Connect Ecosystem

Beyond Databricks-native Managed Connectors, the **Partner Connect** ecosystem lets you integrate certified third-party ingestion tools (ETL/ELT vendors) directly from the Databricks workspace UI, extending connectivity to sources not covered by native connectors.

---

## Demo — Enterprise Data Ingestion with Lakeflow Connect

A tour of **Lakeflow Connect Managed Connectors** — a point-and-click UI for ingesting data from external enterprise SaaS/database sources (Salesforce, Workday, ServiceNow, Google, SQL Server, and others), as an alternative to the file-based `read_files()` methods covered in earlier demos.

### Where this fits in the docs

Under Databricks' Data Engineering documentation, **Lakeflow Connect** is one of three main areas (alongside DLT and Jobs) and covers two paths:

- **Standard connectors** — the cloud-storage-based ingestion already covered in this course (`CREATE OR REFRESH STREAMING TABLE ... AS SELECT * FROM STREAM read_files(...)`, plus Kafka/Kinesis streaming ingestion).
- **Managed connectors** — the point-and-click SaaS/database connectors this demo focuses on, covering how they authenticate, orchestrate, and incrementally sync from source applications.

Databricks adds new managed connectors frequently, so the exact list of available connectors is worth checking against current docs rather than treating any specific list as fixed.

### Getting to the connector UI

Two equivalent entry points:
- **Data Ingestion** in the left sidebar → opens the "Add data" page.
- **New → Add or upload data** → same destination.

From the "Add data" page: the top section lists Databricks-managed connectors currently available (Salesforce, ServiceNow, Workday, SQL Server, Google, etc. — subject to change). Below that: a manual **Upload file** option (create a table or add to a volume directly — not the preferred method, but available), a **Fivetran** partner-connector section for sources without a native managed connector (e.g. OneDrive), and legacy **DBFS** upload (no longer recommended — volumes are the modern replacement).

### Setting up a managed connector (walkthrough, using a blocked Salesforce example)

The lab environment intentionally disables actually connecting to Salesforce, but the setup flow is a short wizard:

1. Name the ingestion pipeline.
2. Pick the destination catalog to write into.
3. Provide (or create) a connection with the source's authentication details.
4. Click **Create**, **Update**, **Continue** — the connection is validated and the source's available tables are listed.
5. Select which tables to ingest (e.g. specific Salesforce objects).
6. Choose the destination catalog/schema for the ingested tables (a new schema can be created here).
7. **Save and run.**

### What happens behind the scenes

- Managed connectors are backed by **DLT** (Delta Live Tables / Lakeflow declarative pipelines) — the same pipeline UI seen elsewhere in the course opens automatically after setup, showing connect → create → wait for resources → initialize → pipeline graph stages.
- The pipeline graph view visualizes the ingestion: raw data lands, a view is created, and ultimately a **streaming table** is built per source object for efficient incremental sync (only new/modified records processed on each run).
- Resulting tables land automatically in the chosen schema — no separate manual step needed.
- Ingestion can be scheduled directly from the pipeline's update-details view (click **Schedule**, configure the cadence).

### Takeaway

Managed connectors trade the flexibility of hand-written `read_files()`/Auto Loader code for a fully point-and-click experience covering authentication, incremental sync logic, and scheduling — useful specifically for enterprise SaaS and database sources rather than files already sitting in cloud object storage.

---

## Module 7 — Additional Features and Ingesting into Existing Delta Tables

### A. What's Next: Features Outside This Course

Three additional Databricks capabilities that extend beyond Lakeflow Connect's managed connectors, useful as an ingestion architecture matures:

**Lakehouse Federation** — lets you **query external data sources without moving the data**. Especially useful for ad hoc reporting, proof-of-concept work, the exploratory phase of new ETL pipelines/reports, and supporting workloads during incremental migration. Supports sources like MySQL, PostgreSQL, SQL Server, Snowflake, Redshift, Synapse, and BigQuery via federation connectors.

**Zerobus** *(coming soon)* — a Lakeflow Connect API that lets developers **write event data directly to the lakehouse** at very high throughput (~100 MB/s) with near real-time latency (under 5 seconds). Simplifies ingestion for IoT, clickstreams, application logging, and telemetry — data flows through a buffer straight into Unity Catalog tables.

**Delta Sharing** — an open protocol to **securely share live data** across platforms, clouds, and regions (including with non-Databricks customers on any cloud/on-prem system), without copying or duplicating data between organizations or business units.

### B. Databricks Marketplace

An **open exchange for data products**, powered by Delta Sharing. Assets available through the Marketplace include:

- Datasets
- Notebooks
- Dashboards
- ML Models
- Solution Accelerators

### C. Delta Sharing with Databricks Marketplace

Getting started with a data asset from the Marketplace is a simple 3-step flow: (1) open the Marketplace and browse listings, (2) request/get access to a listing, (3) the shared data asset appears directly as a table you can query in your workspace — no manual data movement required.

### D. Updates, Inserts, and Deletes on Delta Tables with MERGE INTO

**`MERGE INTO`** applies updates, insertions, and deletions from a source table into a target Delta table in a **single atomic operation**. It supports schema enforcement or schema evolution, and branches its behavior depending on whether a source row matches a target row:

| Case | Action |
|---|---|
| **Matched rows** | UPDATE or DELETE |
| **Unmatched rows by target** (row exists in source, not target) | INSERT |
| **Unmatched rows by source** (row exists in target, not source) | UPDATE or DELETE (optional) |

This makes `MERGE INTO` the standard tool for **slowly changing dimensions (SCDs)**, incremental loads, and change data capture (CDC) scenarios.

**Example walkthrough used in the lesson:** a `target_table` of users (`peter`, `zebi`, both status `current`) is merged with a `source_table` describing three kinds of changes — `peter: delete` (remove from target), `zebi: update` (change email), `samarth: new` (insert as a new row). After the `MERGE INTO`, `peter` is gone, `zebi`'s email is updated, and `samarth` is a new row in `target_table`.

**MERGE INTO syntax (general form, matching the lesson's step-by-step build-up):**

```sql
MERGE INTO target_table AS target
USING source_table AS source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update' THEN
  UPDATE SET *
WHEN MATCHED AND source.status = 'delete' THEN
  DELETE
WHEN NOT MATCHED THEN
  INSERT *
```

Steps as broken down in the lesson: (1) declare target and source tables, (2) specify the join condition for merging (e.g. `ON target.id = source.id`), (3) first `WHEN MATCHED` clause (e.g. update), (4) second `WHEN MATCHED` clause (e.g. delete), (5) `WHEN NOT MATCHED` clause to insert new rows, (6) final result — a fully updated `target_table` reflecting all three change types in one operation.

---

## Demo — Data Ingestion with Merge Into (Bonus)

A hands-on companion to Module 7's `MERGE INTO` theory — walks through upserts and deletes against a `main_users_target` Delta table using an incoming `update_users_source` table, then covers schema enforcement and schema evolution behavior.

### The merge

Starting state: `main_users_target` has 4 rows. Incoming `update_users_source` has 4 rows describing three kinds of changes: a row to delete, a row to update (email changed), and two brand-new rows to insert.

```sql
MERGE INTO main_users_target AS target
USING update_users_source AS source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update' THEN
  UPDATE SET target.email = source.email, target.status = source.status
WHEN MATCHED AND source.status = 'delete' THEN
  DELETE
WHEN NOT MATCHED THEN
  INSERT (id, first_name, email, signup_date, status)
  VALUES (source.id, source.first_name, source.email, source.signup_date, source.status)
```

- `ON target.id = source.id` is the join condition that decides which target rows a given source row matches.
- Each `WHEN MATCHED` clause can carry its own extra condition (here, branching on `source.status`) to decide between an update and a delete for matched rows.
- `WHEN NOT MATCHED` handles source rows with no corresponding target row — treated as new inserts.
- Result: 1 row updated, 1 row deleted, 2 rows inserted — confirmed both by the operation's affected-row summary and by re-querying the target table.

### Inspecting the merge with Delta history

- `DESCRIBE HISTORY main_users_target` shows the merge as its own table version, with `operationMetrics` reporting rows matched, rows inserted, rows deleted, and files added/removed.
- Delta's time travel still works against a merged table: `SELECT * FROM main_users_target VERSION AS OF 1` returns the table as it looked before the merge; omitting `VERSION AS OF` returns the current (post-merge) state.
- A Delta table with predictive optimization enabled may also show automatic `OPTIMIZE` operations appearing in its history alongside the merge.

### Schema enforcement (the default)

Running a `MERGE INTO` where the source table has an extra column not present in the target (e.g. a new `country` column) **fails with a schema mismatch error** by default — `MERGE INTO` enforces that the target's existing schema is not silently changed.

### Schema evolution (opt-in)

To let `MERGE INTO` add the new column to the target automatically, use `MERGE WITH SCHEMA EVOLUTION INTO` instead of plain `MERGE INTO` (available Databricks Runtime 15.2+; the lesson used 16.4) — otherwise the statement is unchanged:

```sql
MERGE WITH SCHEMA EVOLUTION INTO main_users_target AS target
USING new_users_source AS source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update' THEN
  UPDATE SET *
WHEN MATCHED AND source.status = 'delete' THEN
  DELETE
WHEN NOT MATCHED THEN
  INSERT *
```

- After running this, the target table gains the `country` column; rows that existed before the merge get `NULL` for `country` until backfilled separately.
- An older alternative — setting the Spark configuration `spark.databricks.delta.schema.autoMerge.enabled = true` — achieves similar schema-evolution behavior, but as a session/cluster-wide setting rather than a per-statement opt-in, so it's easy to forget it's on and get unwanted schema changes elsewhere. The explicit `MERGE WITH SCHEMA EVOLUTION INTO` syntax is the safer, scoped choice.

### Takeaway

`MERGE INTO` is the standard tool for combining upserts, deletes, and inserts into one atomic operation against an existing Delta table — schema enforcement is the safe default, with schema evolution available explicitly per-statement when the incoming data legitimately adds new columns.

