# OnlinePajak — Senior Data Engineer Take-Home Test

**Candidate:** Ariq Naufal
**Stack:** Python · dbt · Snowflake · Apache Airflow · Docker

---

## Table of Contents
1. [Architecture Overview](#1-architecture-overview)
2. [Infrastructure & Tools](#2-infrastructure--tools)
3. [Ingestion Strategy per Source](#3-ingestion-strategy-per-source)
4. [Why This Architecture?](#4-why-this-architecture)
5. [dbt Data Modeling](#5-dbt-data-modeling)
6. [Automation with Airflow](#6-automation-with-airflow)
7. [How to Run](#7-how-to-run)
8. [Verification](#8-verification)

---

## 1. Architecture Overview

### Pattern: ELT (Extract → Load → Transform)

This pipeline follows the **ELT** pattern, not ETL. The distinction is intentional:

|                         | ETL (traditional)                        | ELT (this project)                             |
| ----------------------- | ---------------------------------------- | ---------------------------------------------- |
| Order                   | Extract → **Transform** → Load           | Extract → **Load** → Transform                 |
| Transformation location | Outside the warehouse (application code) | **Inside** the warehouse (dbt + Snowflake SQL) |
| Raw data preserved?     | ❌ No — transformed before landing        | ✅ Yes — raw layer always available             |
| Scalability             | Limited by application server            | Leverages Snowflake's elastic compute          |

> **Why ELT?** Snowflake is purpose-built for large-scale SQL computation. By loading raw data first and transforming inside Snowflake via dbt, we eliminate a separate transformation server, gain full lineage visibility, and can re-run any transformation step without touching the source systems.

---

### Data Flow

![Data Flow Architecture](images/dataflow.jpg)

---

### Layer Responsibilities

| #   | Layer            | Schema         | Managed by    | What it does                                                                                                |
| --- | ---------------- | -------------- | ------------- | ----------------------------------------------------------------------------------------------------------- |
| 1   | **Raw**          | `RAW_DATA`     | Python script | Stores exact copies of source files — no transformations, full audit trail. Re-runnable from scratch.       |
| 2   | **Staging**      | `STAGING`      | dbt (view)    | Type casting, column renaming, basic filters. One model per source. No joins.                               |
| 3   | **Intermediate** | `INTERMEDIATE` | dbt (view)    | Business joins. Builds `dim_*` (dimensions) and `fct_*` (facts) with `class_id` enriched from student data. |
| 4   | **Mart**         | `MART`         | dbt (table)   | Aggregated, query-ready output. Materialized as a physical table for fast BI/analytics.                     |

### Key Design Decisions

- **Views for staging & intermediate** — zero storage cost; always reflect latest raw data
- **Table for the mart** — aggregation is pre-computed once, making downstream queries fast
- **Incremental ingestion in Python** — watermark column ensures only new daily records are loaded; no re-processing historical data
- **dbt `build` in Airflow** — runs models **and** data tests together; if a test fails, the DAG task fails and alerts the team before bad data reaches the mart

---

## 2. Infrastructure & Tools

| Layer                | Tool                                  | Reason                                                      |
| -------------------- | ------------------------------------- | ----------------------------------------------------------- |
| **Data Warehouse**   | Snowflake                             | Cloud-native, scalable, pay-per-query, auto-scaling compute |
| **Ingestion**        | Python + pandas + snowflake-connector | Lightweight, no extra infrastructure needed                 |
| **Transformation**   | dbt (dbt-snowflake)                   | SQL-based, version-controlled, built-in lineage + testing   |
| **Orchestration**    | Apache Airflow 2.9                    | Industry standard, DAG-based dependencies, retries, UI      |
| **Containerization** | Docker + Docker Compose               | Reproducible environment, easy setup on any machine         |

### Snowflake Configuration

| Parameter | Value                                         |
| --------- | --------------------------------------------- |
| Account   | `PIQDTKF-GS84424`                             |
| Database  | `ONLINEPAJAK_DB`                              |
| Warehouse | `COMPUTE_WH`                                  |
| Role      | `ACCOUNTADMIN`                                |
| Schemas   | `RAW_DATA`, `STAGING`, `INTERMEDIATE`, `MART` |

---

## 3. Ingestion Strategy per Source

### Strategy: Incremental Watermark Load

All three sources use a **watermark-based incremental** strategy. On every run, the pipeline:
1. Queries `MAX(watermark_column)` from the existing Snowflake table
2. Reads the full source file
3. Filters to only rows **newer** than the watermark
4. **Appends** only the new rows (no full reload)

On the **first run** (table doesn't exist yet):
- The full source file is loaded
- The table is auto-created from the DataFrame schema via `write_pandas(auto_create_table=True)`

---

### `students.csv` → `RAW_STUDENTS`

| Property          | Value                                                                                                      |
| ----------------- | ---------------------------------------------------------------------------------------------------------- |
| Format            | CSV                                                                                                        |
| Rows              | 1,200                                                                                                      |
| Watermark column  | `UPDATED_AT`                                                                                               |
| Why `UPDATED_AT`? | Students can change `enrollment_status` — using `UPDATED_AT` captures re-activated or deactivated students |
| Filter in staging | Only `enrollment_status = 'ACTIVE'` students flow to downstream models                                     |

### `attendance.csv` → `RAW_ATTENDANCE`

| Property          | Value                                                                                       |
| ----------------- | ------------------------------------------------------------------------------------------- |
| Format            | CSV                                                                                         |
| Rows              | 5,000                                                                                       |
| Watermark column  | `CREATED_AT`                                                                                |
| Why `CREATED_AT`? | Attendance records are immutable once created — new records always have larger `CREATED_AT` |
| Grain             | 1 row per student per day                                                                   |

### `assessments.json` → `RAW_ASSESSMENTS`

| Property          | Value                                                                                    |
| ----------------- | ---------------------------------------------------------------------------------------- |
| Format            | JSON (array)                                                                             |
| Rows              | 3,000                                                                                    |
| Watermark column  | `CREATED_AT`                                                                             |
| Why `CREATED_AT`? | Same as attendance — assessments are immutable events                                    |
| Extra column      | `score_pct` computed in staging (`score / max_score * 100`) to normalize across subjects |

---

## 4. Why This Architecture?

### Separation of Concerns (3-layer dbt)

```
RAW → STAGING → INTERMEDIATE → MART
```

| Layer        | Schema         | Materialization | Responsibility                                            |
| ------------ | -------------- | --------------- | --------------------------------------------------------- |
| Raw          | `RAW_DATA`     | Table (Python)  | Unmodified source data, full audit trail                  |
| Staging      | `STAGING`      | View            | Type casting, column renaming, no joins                   |
| Intermediate | `INTERMEDIATE` | View            | Business-level joins, dimension building, fact enrichment |
| Mart         | `MART`         | Table           | Aggregated, business-ready output for reporting           |

**Why this separation?**

- **Raw layer** preserves the original data untouched — you can always re-derive everything from it
- **Staging views** are free (no storage cost) and keep cleaning isolated from business logic
- **Intermediate views** decouple the mart from the raw source — the mart doesn't know how data was ingested
- **Mart as a table** materializes the expensive aggregation once for fast query performance

### Incremental Load vs Full Refresh

| Approach                 | Pros                                    | Cons                                           |
| ------------------------ | --------------------------------------- | ---------------------------------------------- |
| Full refresh             | Simple, always correct                  | Re-processes all data — slow & costly at scale |
| **Incremental (chosen)** | Fast, low cost, scales with data volume | Requires reliable watermark column             |

At daily scale (thousands of new rows/day), incremental loading reduces Snowflake compute usage significantly compared to re-loading all historical data on every run.

### Docker for Reproducibility

Packaging Airflow in Docker ensures:
- No "works on my machine" issues — same environment in Dev, Staging, and Production
- Easy CI/CD integration (can push the image to a registry)
- The `LocalExecutor` pattern keeps infrastructure simple for a single-node setup

---

## 5. dbt Data Modeling

### Model Lineage

![Model Lineage](images/lineage.png)

### `class_daily_performance` Output Columns

| Column                     | Type    | Description                                  |
| -------------------------- | ------- | -------------------------------------------- |
| `class_id`                 | VARCHAR | Unique class identifier                      |
| `grade_level`              | VARCHAR | Grade level (e.g. Grade 7, Grade 8)          |
| `date`                     | DATE    | Calendar date                                |
| `total_students`           | INTEGER | Active enrolled students in the class        |
| `students_with_attendance` | INTEGER | Students with any attendance record that day |
| `present_count`            | INTEGER | Students marked PRESENT                      |
| `absent_count`             | INTEGER | Students marked ABSENT                       |
| `attendance_rate`          | FLOAT   | `present_count / total_students` (0.0–1.0)   |
| `students_with_assessment` | INTEGER | Students with any assessment that day        |
| `assessment_count`         | INTEGER | Total assessments taken                      |
| `avg_score`                | FLOAT   | Average normalized score (0–100%)            |

---

## 6. Automation with Airflow

### DAG: `etl_pipeline`

![Airflow DAG](images/dags.png)

- **Task 1 — `ingest_raw_data`:** Runs the Python incremental ingestion script. Connects to Snowflake, detects new rows via watermark, and appends them.
- **Task 2 — `dbt_run`:** Runs `dbt build` which executes all models **and** all data tests. If tests fail, the task fails and the team is alerted.
- **Retry policy:** 1 retry with 5-minute delay on failure

### Docker Services

```
docker-compose.yml
├── postgres          → Airflow metadata database (task states, logs)
├── airflow-init      → One-time: DB migration + admin user creation
├── airflow-webserver → UI on port 8090
└── airflow-scheduler → Parses DAGs, triggers tasks on schedule
```

All services share a common image built from the project `Dockerfile` which extends `apache/airflow:2.9.3` and installs `dbt-snowflake` and `snowflake-connector-python`.

---

## 7. How to Run

### Option A — Docker + Airflow (Recommended)

**Prerequisites:** Docker Desktop installed and running.

```bash
# Step 1: Enter project directory
cd /path/to/onlinepajak

# Step 2: Initialize Airflow (first time only)
#   → Migrates the metadata DB
#   → Creates admin user (admin/admin)
docker compose up airflow-init

# Step 3: Start all services in background
docker compose up -d airflow-webserver airflow-scheduler

# Step 4: Open Airflow UI
open http://localhost:8090
# Login: admin / admin

# Step 5: Trigger the DAG manually
# → Find 'etl_pipeline' → click ▶ (Trigger DAG)
# → Or wait — it runs automatically @daily

# Step 6: Stop everything
docker compose down
```

---

### Option B — Run Manually (Local Python + dbt)

**Prerequisites:** Python 3.9+

```bash
# Step 1: Install dependencies
python3 -m pip install -r requirements.txt

# Step 2: Add dbt to PATH (macOS)
export PATH="$PATH:$HOME/Library/Python/3.9/bin"

# Step 3: Run incremental ingestion
cd /path/to/onlinepajak
python3 ingest_to_snowflake.py

# Step 4: Run dbt transformations + tests
cd onlinepajak_dbt
dbt build --profiles-dir .

# Run only specific models
dbt run -s staging         # staging views only
dbt run -s intermediate    # intermediate dims + facts
dbt run -s marts           # final mart table
```

---

## 8. Verification

### Check raw tables in Snowflake

```sql
SELECT COUNT(*) FROM ONLINEPAJAK_DB.RAW_DATA.RAW_STUDENTS;      -- 1,200
SELECT COUNT(*) FROM ONLINEPAJAK_DB.RAW_DATA.RAW_ATTENDANCE;    -- 5,000
SELECT COUNT(*) FROM ONLINEPAJAK_DB.RAW_DATA.RAW_ASSESSMENTS;   -- 3,000
```

### Check the final mart output

```sql
-- Preview class daily performance
SELECT *
FROM ONLINEPAJAK_DB.MART.CLASS_DAILY_PERFORMANCE
ORDER BY class_id, grade_level, date
LIMIT 20;

-- Attendance rate by class and grade
SELECT class_id, grade_level, AVG(attendance_rate) AS avg_attendance_rate
FROM ONLINEPAJAK_DB.MART.CLASS_DAILY_PERFORMANCE
GROUP BY class_id, grade_level
ORDER BY avg_attendance_rate DESC;

-- Average score trend over time
SELECT date, ROUND(AVG(avg_score), 2) AS daily_avg_score
FROM ONLINEPAJAK_DB.MART.CLASS_DAILY_PERFORMANCE
WHERE avg_score IS NOT NULL
GROUP BY date
ORDER BY date;
```

### Verify incremental behavior

```bash
# Run the pipeline twice — second run should load 0 new rows
python3 ingest_to_snowflake.py

# Expected output on 2nd run:
# INFO | → Watermark: 2025-xx-xx | New rows: 0
# INFO | → No new rows for RAW_STUDENTS. Skipping.
```
