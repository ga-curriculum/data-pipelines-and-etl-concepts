
# Module 9: Data Pipelines and ETL Concepts

![Module 9 - Data Pipelines & ETL](https://img.shields.io/badge/Module_9-Data_Pipelines_%26_ETL-58A6FF?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Duration](https://img.shields.io/badge/Duration-120_min-3FB950?style=for-the-badge)
![Tool - Apache Airflow](https://img.shields.io/badge/Tool-Apache_Airflow-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Level - Intermediate](https://img.shields.io/badge/Level-Intermediate-F78166?style=for-the-badge)

**Session Time:** 120 minutes

---

## Prerequisites

- Solid working knowledge of SQL (joins, aggregations, subqueries)
- Python fundamentals — functions, loops, dictionaries, file I/O
- Familiarity with pandas for reading and manipulating tabular data
- Awareness of relational databases and cloud data warehouses (covered in Modules 7–8)
- A working Python 3.8+ environment with pip

---

## Table of Contents

- [Learning Objectives](#learning-objectives)
- [What You Will Learn](#what-you-will-learn)
- [Section 1: ETL vs. ELT — Choosing the Right Approach](#section-1-etl-vs-elt--choosing-the-right-approach)
- [Section 2: Apache Airflow — Orchestrating Pipelines at Scale](#section-2-apache-airflow--orchestrating-pipelines-at-scale)
- [Section 3: Transforming and Testing Data Quality](#section-3-transforming-and-testing-data-quality)
- [Wrap-Up Reflection](#wrap-up-reflection)
- [Resources](#resources)

---

## Learning Objectives

By the end of this module, you'll be able to:

- Design ETL and ELT workflows for data integration, selecting the right approach based on scale and tooling constraints
- Transform raw data into structured, analysis-ready formats using Python and Apache Airflow
- Document and test pipeline processes for reliability, applying data quality checks within an orchestrated workflow

---

## What You Will Learn

Modern organizations rarely work with data that starts clean and organized in one place. Sales data arrives as CSVs from regional teams. Customer records live in a transactional database. Behavioral events stream in from web APIs. A data pipeline is the infrastructure that brings all of this together — extracting data from its sources, reshaping it into a consistent format, and loading it somewhere it can be analyzed at scale.

In this module, you will learn the two dominant patterns for building pipelines: ETL (Extract, Transform, Load) and ELT (Extract, Load, Transform). You will then move from theory into practice by building a real pipeline using Apache Airflow, the most widely used open-source workflow orchestration tool in the data engineering ecosystem. By the end of the session, you will understand not just how to move data, but how to make that movement reliable, repeatable, and observable.

> 💡 **Big idea:** A data pipeline is not just a script that runs once — it is a scheduled, monitored, fault-tolerant system that your organization depends on every day, and Apache Airflow gives you the structure to build it that way.

---

## Section 1: ETL vs. ELT — Choosing the Right Approach

### What is a Data Pipeline?

A data pipeline is an automated sequence of steps that moves data from one or more sources to a destination, applying transformations along the way. Think of it as an assembly line for data: raw materials arrive at one end, go through a series of processing stations, and emerge as a finished product ready for use.

The two dominant architectural patterns are **ETL** (Extract, Transform, Load) and **ELT** (Extract, Load, Transform). They differ in one critical dimension: *where* the transformation happens.

![ETL vs ELT Pipeline Diagram](assets/etl_vs_elt_pipeline.png)

### ETL — Transform Before Loading

In the ETL pattern, data is:
1. **Extracted** from source systems (databases, APIs, files)
2. **Transformed** on a dedicated processing server or compute layer
3. **Loaded** into the target system in a clean, structured format

ETL was the dominant pattern for decades because enterprise data warehouses (running on-premise hardware) were expensive to compute on. Transforming data externally — on a separate ETL server — protected the warehouse from heavy processing loads.

**When ETL still makes sense:**
- You are working with sensitive data (PII, financial records) that must be masked or encrypted *before* entering the warehouse
- Your target system has limited compute capacity or charges per query
- Your transformation logic is too complex to express cleanly in SQL

### ELT — Transform Inside the Warehouse

In the ELT pattern:
1. **Extracted** from source systems
2. **Loaded** as-is (raw) into the cloud warehouse
3. **Transformed** inside the warehouse using SQL or tools like dbt

ELT became practical when cloud warehouses (BigQuery, Snowflake, Redshift) arrived with elastic, on-demand compute. Now it is cheaper and faster to land raw data in the warehouse and use the warehouse's own massive parallel processing engine to transform it.

**When ELT is the better choice:**
- You are using a cloud-scale warehouse with elastic compute
- Transformation logic can be expressed in SQL (which covers the vast majority of analytics use cases)
- You need raw data preserved for audit trails or re-processing

### Decision Flowchart

```mermaid
flowchart TD
    A([Start: Designing a new pipeline]) --> B{Must data be\ntransformed before\nentering the warehouse?}

    B -->|Yes — PII masking,\nencryption, strict schema| C{Can your source system\nhandle the compute load?}
    B -->|No| D{Is your target warehouse\ncompute-elastic?}

    C -->|Yes| E([Use ETL\nTransform at source])
    C -->|No| F([Use ETL\nDedicated transform server])

    D -->|Yes — BigQuery,\nSnowflake, Redshift| G([Use ELT\nTransform inside warehouse])
    D -->|No — on-premise\nor limited budget| H([Use ETL\nProtect warehouse compute])

    style A    fill:#161B22,stroke:#58A6FF,color:#E6EDF3
    style B    fill:#161B22,stroke:#E3B341,color:#E6EDF3
    style C    fill:#161B22,stroke:#F78166,color:#E6EDF3
    style D    fill:#161B22,stroke:#58A6FF,color:#E6EDF3
    style E    fill:#161B22,stroke:#F78166,color:#E6EDF3
    style F    fill:#161B22,stroke:#F78166,color:#E6EDF3
    style G    fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style H    fill:#161B22,stroke:#BC8CFF,color:#E6EDF3
```

### ETL vs. ELT Comparison

| Dimension | ETL | ELT |
|-----------|-----|-----|
| **Transform location** | External server before load | Inside the warehouse after load |
| **Latency** | Higher — transformation adds time before data is queryable | Lower — raw data is available immediately |
| **Compute load** | On ETL server (separate cost) | On warehouse compute (often bundled) |
| **Best tools** | Talend, Informatica, custom Python, pandas | dbt, BigQuery SQL, Snowflake SQL, Spark SQL |
| **Data sensitivity** | Better — PII can be masked before warehouse entry | Requires careful access controls on raw tables |
| **Use case example** | Healthcare records masked before entering analytics DB | E-commerce clickstream landed raw, modeled with dbt |
| **Raw data preserved** | Usually not — only clean data is stored | Yes — raw data stays as a permanent audit layer |

> 🧠 **Key concept:** The shift from ETL to ELT mirrors the shift from on-premise to cloud warehouses. When compute was scarce and expensive, you protected the warehouse. When compute is elastic and cheap, you move the logic inside.

### Follow-Along: A Simple Python ETL Pipeline (No Airflow Yet)

Before introducing Airflow, let's see a minimal ETL pipeline written as plain Python. This helps you understand what Airflow is *orchestrating* — the logic itself is just functions.

```python
import pandas as pd
from datetime import datetime

# ── EXTRACT ─────────────────────────────────────────────────────────────────
def extract(filepath: str) -> pd.DataFrame:
    """Read raw sales data from a CSV file."""
    df = pd.read_csv(filepath, dtype=str)  # keep all columns as strings initially
    print(f"Extracted {len(df)} rows from {filepath}")
    return df

# ── TRANSFORM ────────────────────────────────────────────────────────────────
def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and standardize the raw data."""
    # 1. Drop rows missing the primary key
    df = df.dropna(subset=["order_id"])

    # 2. Standardize status to lowercase
    df["status"] = df["status"].str.strip().str.lower()

    # 3. Parse order_date — handles multiple date formats automatically
    df["order_date"] = pd.to_datetime(df["order_date"], infer_datetime_format=True, errors="coerce")
    df = df.dropna(subset=["order_date"])  # drop rows with unparseable dates

    # 4. Cast numeric columns — coerce converts non-numeric values to NaN
    df["quantity"]   = pd.to_numeric(df["quantity"],   errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df = df.dropna(subset=["quantity", "unit_price"])

    # 5. Recalculate total_amount to correct data entry errors
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    # 6. Remove rows with impossible values
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]

    print(f"Transformation complete. {len(df)} rows remain after cleaning.")
    return df

# ── LOAD ─────────────────────────────────────────────────────────────────────
def load(df: pd.DataFrame, output_path: str) -> None:
    """Write the cleaned data to a CSV file (or a database in production)."""
    df.to_csv(output_path, index=False)
    print(f"Loaded {len(df)} rows to {output_path}")

# ── RUN ───────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    raw    = extract("data/raw_sales.csv")
    clean  = transform(raw)
    load(clean, "outputs/clean_sales.csv")
```

This script works, but it has no scheduling, no retry logic, no monitoring, and no way to run steps in parallel. That is exactly the problem Apache Airflow solves.

---

## Section 2: Apache Airflow — Orchestrating Pipelines at Scale

### What is Apache Airflow?

Apache Airflow is an open-source platform for programmatically authoring, scheduling, and monitoring data workflows. Instead of writing a single script that runs top to bottom, you define your pipeline as a **Directed Acyclic Graph (DAG)** — a collection of tasks and the dependencies between them.

> ⚠️ **Critical distinction:** Airflow is an **orchestrator**, not a data mover. The DAG defines *when* and *in what order* tasks run — the tasks themselves contain the logic that actually moves or transforms data. Airflow is the conductor; your Python functions are the musicians.

### Core Concepts

| Concept | What it is | Example |
|---------|-----------|---------|
| **DAG** | The pipeline itself — a graph of tasks with no circular dependencies | `sales_etl_pipeline` runs daily |
| **Task** | One unit of work; a node in the DAG graph | `transform_data` |
| **Operator** | A template defining *what kind* of work a task does | `PythonOperator`, `BashOperator` |
| **Sensor** | A special Operator that waits for a condition before proceeding | `FileSensor` waits for a file to appear |
| **XCom** | Cross-task communication — push/pull small data between tasks | Task A pushes a row count; Task B reads it |
| **Schedule interval** | How often the DAG runs | `"@daily"`, `"0 6 * * *"` (6 AM daily) |
| **Connection** | Stored credential for an external system | Postgres connection with host, port, password |

### DAG Structure

```mermaid
flowchart LR
    A[extract_sales] --> B[validate_data]
    B -->|All checks pass| C[transform_data]
    B -->|Validation fails| D[handle_errors]
    C --> E[load_to_warehouse]
    E --> F[send_notification]

    style A fill:#161B22,stroke:#58A6FF,color:#E6EDF3
    style B fill:#161B22,stroke:#E3B341,color:#E6EDF3
    style C fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style D fill:#161B22,stroke:#F78166,color:#E6EDF3
    style E fill:#161B22,stroke:#3FB950,color:#E6EDF3
    style F fill:#161B22,stroke:#BC8CFF,color:#E6EDF3
```

The `>>` operator (bitshift right) defines task dependencies in Airflow DAGs:

```python
extract_sales >> validate_data >> transform_data >> load_to_warehouse >> send_notification
```

This reads: "extract_sales must complete before validate_data starts; validate_data must complete before transform_data starts," and so on.

### Follow-Along: A Minimal Airflow DAG

Here is a complete, runnable Airflow DAG. Save this file in your `$AIRFLOW_HOME/dags/` directory to make Airflow pick it up automatically.

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import logging

# ── Default arguments apply to every task in this DAG ─────────────────────
default_args = {
    "owner": "data-team",
    "depends_on_past": False,        # each daily run is independent
    "email_on_failure": False,
    "retries": 1,                    # retry a failed task once
    "retry_delay": timedelta(minutes=5),
}

# ── DAG definition ─────────────────────────────────────────────────────────
with DAG(
    dag_id="hello_etl",              # unique name — appears in the Airflow UI
    description="Minimal ETL pipeline demonstration",
    schedule_interval="@daily",      # run once per day
    start_date=days_ago(1),          # start from yesterday
    catchup=False,                   # do not backfill historical runs
    default_args=default_args,
    tags=["demo", "module-9"],
) as dag:

    def extract(**context):
        """Simulate extracting data from a source."""
        row_count = 1000  # in reality, you would read from a file or database
        logging.info("Extracted %d rows from source.", row_count)
        # XCom push — share data with downstream tasks
        context["ti"].xcom_push(key="row_count", value=row_count)

    def transform(**context):
        """Simulate transforming the extracted data."""
        row_count = context["ti"].xcom_pull(task_ids="extract_task", key="row_count")
        logging.info("Transforming %d rows...", row_count)
        cleaned_count = row_count - 42  # simulate dropping bad rows
        logging.info("Transformation complete. %d rows remain.", cleaned_count)
        context["ti"].xcom_push(key="clean_count", value=cleaned_count)

    def load(**context):
        """Simulate loading data to a destination."""
        clean_count = context["ti"].xcom_pull(task_ids="transform_task", key="clean_count")
        logging.info("Loading %d rows to warehouse.", clean_count)
        logging.info("Pipeline complete.")

    # ── Task instances (wrap each function in an Operator) ─────────────────
    t1 = PythonOperator(task_id="extract_task",   python_callable=extract,   provide_context=True)
    t2 = PythonOperator(task_id="transform_task", python_callable=transform, provide_context=True)
    t3 = PythonOperator(task_id="load_task",      python_callable=load,      provide_context=True)

    # ── Dependency chain ────────────────────────────────────────────────────
    t1 >> t2 >> t3
```

> 💡 **Insight:** Notice that `provide_context=True` passes the Airflow context dictionary (including `ti`, the task instance) to each Python function. This is what enables XCom communication between tasks.

### Scheduling with Cron Expressions

Airflow's `schedule_interval` accepts standard cron expressions:

| Expression | Meaning |
|-----------|---------|
| `"@hourly"` | Every hour |
| `"@daily"` | Every day at midnight |
| `"0 6 * * *"` | Every day at 6:00 AM |
| `"0 9 * * 1"` | Every Monday at 9:00 AM |
| `"0 */4 * * *"` | Every 4 hours |
| `None` | Only run when manually triggered |

---

## Section 3: Transforming and Testing Data Quality

### Why Data Quality Matters

The value of a pipeline is only as good as the data it delivers. A pipeline that silently passes bad data downstream is worse than one that fails loudly — at least a failure is visible. Embedding data quality checks directly into your pipeline tasks creates a **quality gate**: if the data does not meet defined standards, the pipeline stops and alerts the team.

### The Five Dimensions of Data Quality

| Dimension | Definition | How to Check |
|-----------|-----------|-------------|
| **Completeness** | All required fields are present and non-null | `df["email"].isnull().mean()` |
| **Consistency** | Values conform to expected formats and conventions | Check status values against an allowed set |
| **Validity** | Values fall within acceptable ranges for the domain | Assert `unit_price > 0`, `order_date <= today` |
| **Timeliness** | Data arrives within the expected time window | Flag records with `order_date > datetime.now()` |
| **Uniqueness** | Primary key columns contain no duplicate values | `df["order_id"].duplicated().sum()` |

### Common Transformation Patterns

```python
import pandas as pd
from datetime import datetime

def transform_row(df: pd.DataFrame) -> pd.DataFrame:
    """Apply common data cleaning patterns to a sales DataFrame."""

    # ── 1. Deduplication — keep the first occurrence of each order_id ──────
    df = df.drop_duplicates(subset=["order_id"], keep="first")

    # ── 2. Type casting — coerce converts invalid values to NaN ────────────
    df["quantity"]   = pd.to_numeric(df["quantity"],   errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")

    # ── 3. Null handling — drop rows missing critical columns ───────────────
    df = df.dropna(subset=["order_id", "quantity", "unit_price"])

    # ── 4. Normalization of categorical values ─────────────────────────────
    # Map all status variants to a canonical set
    status_aliases = {
        "complete": "completed",
        "done":     "completed",
        "finished": "completed",
    }
    df["status"] = (
        df["status"].str.strip().str.lower()
        .map(lambda v: status_aliases.get(v, v))
    )

    # ── 5. Derived column recalculation ────────────────────────────────────
    # Recalculate total_amount to correct data entry errors
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    # ── 6. Range validity — remove impossible values ───────────────────────
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]

    return df
```

### Writing a Validation Function

The key principle is to write validation as a *separate, independent function* that you test before wrapping it in an Airflow task.

```python
def validate_quality(df: pd.DataFrame, thresholds: dict) -> dict:
    """
    Run data quality checks on a DataFrame.
    Returns a summary dict with pass/fail status for each check.
    Raises ValueError if any critical threshold is exceeded.
    """
    total = len(df)
    results = {}

    # Check 1: Null rate in customer_email
    null_count = df["customer_email"].isnull().sum() + (df["customer_email"] == "").sum()
    null_rate  = null_count / total
    results["null_email_rate"] = round(null_rate, 4)

    # Check 2: Duplicate order_id rate
    dup_count = df["order_id"].duplicated().sum()
    dup_rate  = dup_count / total
    results["duplicate_rate"] = round(dup_rate, 4)

    # Check 3: Future-dated records
    df["order_date_parsed"] = pd.to_datetime(df["order_date"], errors="coerce")
    future_count = (df["order_date_parsed"] > pd.Timestamp.today()).sum()
    results["future_date_count"] = int(future_count)

    # Threshold enforcement
    if null_rate > thresholds.get("max_null_rate", 0.10):
        raise ValueError(f"Null email rate {null_rate:.1%} exceeds threshold.")
    if dup_rate > thresholds.get("max_dup_rate", 0.05):
        raise ValueError(f"Duplicate rate {dup_rate:.1%} exceeds threshold.")

    return results


# ── Test the function independently before adding it to a DAG ──────────────
if __name__ == "__main__":
    import pandas as pd

    # Create a small test DataFrame with known issues
    test_data = pd.DataFrame({
        "order_id":       ["001", "002", "002", "004"],  # row 3 is a duplicate
        "customer_email": ["a@b.com", "", "c@d.com", "e@f.com"],  # row 2 is empty
        "order_date":     ["2024-01-15", "2024-02-20", "2024-03-01", "2025-01-10"],
    })

    thresholds = {"max_null_rate": 0.30, "max_dup_rate": 0.30}  # relaxed for test

    results = validate_quality(test_data, thresholds)
    print("Validation results:", results)

    # Simple assertions — if these pass, the function behaves correctly
    assert results["null_email_rate"] == 0.25, "Expected 25% null email rate"
    assert results["duplicate_rate"]  == 0.25, "Expected 25% duplicate rate"
    print("All assertions passed.")
```

> ✅ **Best practice:** Always test your transformation and validation functions independently — using small, hand-crafted test DataFrames with known issues — before wrapping them in a DAG task. A function that works correctly in isolation will work correctly in Airflow.

### Data Quality Checks with Assertions (Lightweight Approach)

For teams that do not yet have a dedicated quality framework, simple Python assertions inside Airflow tasks are a practical starting point:

```python
def validate_with_assertions(df: pd.DataFrame) -> None:
    """
    Run assertion-based quality checks.
    Any failed assertion raises AssertionError, which Airflow treats as a task failure.
    """
    # Completeness: no nulls in primary key
    assert df["order_id"].notnull().all(), \
        f"Found {df['order_id'].isnull().sum()} null order_ids."

    # Validity: all prices are positive
    numeric_price = pd.to_numeric(df["unit_price"], errors="coerce")
    assert (numeric_price > 0).all(), \
        f"Found {(numeric_price <= 0).sum()} non-positive unit prices."

    # Consistency: status values are from the allowed set
    allowed_statuses = {"completed", "pending", "cancelled", "refunded"}
    actual_statuses  = set(df["status"].str.strip().str.lower().unique())
    unexpected       = actual_statuses - allowed_statuses
    assert not unexpected, f"Unexpected status values: {unexpected}"

    print("All data quality assertions passed.")
```

> 🧠 **Key concept:** Tools like **Great Expectations** and **dbt tests** take this assertion pattern and make it scalable — they let you define hundreds of expectations in configuration files and generate HTML reports on every pipeline run. For production pipelines, these are worth evaluating as you grow beyond manual assertions.

---

---

## AI Integration: Data Pipelines for AI and ML Systems

![AI Integration](https://img.shields.io/badge/AI_Integration-Enabled-E3B341?style=for-the-badge&logo=anthropic&logoColor=white)

Every AI system depends on data pipelines. A model does not train itself — it trains on data that was extracted from source systems, transformed into a clean and consistent format, and loaded into a training-ready store. The ETL and ELT concepts, Airflow DAG structure, and data quality assertions you learned in this module are the foundation of what the industry calls the **ML data stack**.

### The AI Data Pipeline Pattern

An AI pipeline extends the ETL pattern with two additional stages: feature engineering (transforming raw data into model inputs) and prediction serving (storing model outputs back into the data system). The Airflow DAG structure from this module maps directly onto this extended flow:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# AI training pipeline — extends the ETL pattern you built in this module
with DAG(
    dag_id="daily_churn_model_training",
    schedule_interval="0 2 * * *",   # 2am daily — after nightly ETL completes
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}
) as dag:

    # Stage 1: Extract — same as any ETL pipeline
    extract = PythonOperator(
        task_id="extract_orders",
        python_callable=extract_orders_from_postgres
    )

    # Stage 2: Validate — data quality assertions before the model sees anything
    validate = PythonOperator(
        task_id="validate_training_data",
        python_callable=assert_training_data_quality
    )

    # Stage 3: Feature engineering — transform raw data into model inputs
    build_features = PythonOperator(
        task_id="build_customer_features",
        python_callable=compute_churn_features   # aggregations, lag variables, etc.
    )

    # Stage 4: Train — the model training job itself
    train_model = PythonOperator(
        task_id="train_churn_model",
        python_callable=train_and_evaluate_model
    )

    # Stage 5: Store predictions — write model outputs back to the warehouse
    store_predictions = PythonOperator(
        task_id="store_predictions",
        python_callable=write_predictions_to_bigquery
    )

    # Dependencies — same linear chain pattern from this module
    extract >> validate >> build_features >> train_model >> store_predictions
```

The structure is identical to the ETL DAG you built — the AI-specific logic lives inside the Python callables, not in the DAG structure itself.

### Data Quality Assertions for Training Data

The assertion pattern from this module is especially critical for AI pipelines, because a model will train on whatever data you give it — including corrupt, stale, or imbalanced data — without warning. Bad training data produces a model that appears to work but makes systematically wrong predictions:

```python
def assert_training_data_quality(df):
    """
    Data quality checks specific to ML training data.
    Run these before every training job — never train on unvalidated data.
    """
    # 1. Minimum volume — too few examples = model cannot generalise
    assert len(df) >= 10_000, \
        f"Training set too small: {len(df)} rows. Minimum 10,000 required."

    # 2. Label balance — heavily imbalanced labels produce biased models
    churn_rate = df["churned"].mean()
    assert 0.05 <= churn_rate <= 0.50, \
        f"Label imbalance detected: churn rate = {churn_rate:.1%}. Check data pipeline."

    # 3. No data leakage — features must not contain information from the future
    assert "next_order_date" not in df.columns, \
        "Potential data leakage: next_order_date should not be a training feature."

    # 4. Feature completeness — key features must not have excessive nulls
    null_rates = df[["total_orders", "avg_order_value", "days_inactive"]].isnull().mean()
    assert (null_rates < 0.05).all(), \
        f"Excessive nulls in key features:\n{null_rates[null_rates >= 0.05]}"

    print(f"Training data validated: {len(df):,} rows, churn rate {churn_rate:.1%}")
```

These assertions run as a dedicated DAG task before the training task — if any assertion fails, the pipeline stops and the model does not retrain on bad data. This is the same principle as the `assert_no_nulls` and `assert_valid_statuses` checks from this module, extended to AI-specific failure modes.

### ELT for AI: Raw Data First, Transform Later

The ELT pattern is increasingly preferred for AI pipelines because it preserves raw data — and raw data is what models train on. An ETL pipeline that transforms data before loading it may discard information that later proves useful for a new model version:

```
Raw event logs → BigQuery (raw, untransformed)
                    ↓
             dbt models (feature engineering)
                    ↓
             ml_features.customer_ltv (training-ready)
                    ↓
             Python training script → model artifact
```

Loading raw data first (ELT) means you can recompute features differently for each model experiment without re-extracting from the source system.

> 🧠 **Key insight:** The data engineer building the pipeline and the data scientist training the model are often different people. The pipeline is the contract between them — it determines what data the model sees, in what format, and at what quality level. Every assertion in the pipeline protects the model from training on data that would make it fail in production.

---
### 🧪 Lab Preview: Building Data Pipelines with Airflow

In the companion lab for this module, you will:

1. **Explore** a messy raw CSV and identify data quality issues — null emails, duplicate order IDs, inconsistent regions and statuses, and mixed date formats
2. **Build** a 5-task Airflow DAG with `extract → validate → transform → summarize → log` tasks connected using the `>>` operator
3. **Implement** a data quality validation gate that fails the pipeline if null or duplicate thresholds are exceeded
4. **Apply** a series of transformations in pandas — standardizing strings, parsing dates, recalculating totals, and deduplicating rows
5. **Monitor** the pipeline run in the Airflow UI and inspect task logs to verify each step's output
6. **Generate** a revenue summary report grouped by region and category and answer ETL vs ELT reflection questions

The lab is in [`Lab-Building-Data-Pipelines-with-Airflow/README.md`](./Lab-Building-Data-Pipelines-with-Airflow/README.md).

---

## Wrap-Up Reflection

**Q1 — Apply to a new scenario:**
A logistics company receives nightly shipment feeds from 12 carrier APIs in different formats (JSON, XML, CSV). The data must be joined with an internal customer database before it can be used by the analytics team. Would you design this as ETL or ELT? What would each task in your Airflow DAG look like?

**Q2 — Explain to a colleague:**
A colleague on the business intelligence team asks: "What does Airflow actually do? Can't I just run a Python script on a schedule with a cron job?" How would you explain the operational advantages of Airflow over a raw cron job in two or three sentences?

**Q3 — Anticipate the next module:**
In Module 10, you will automate pipelines with Airflow and Fivetran at scale — including retries, alerts, and multi-environment deployments. Based on what you built today, what do you think the biggest operational challenges are when running pipelines that must be available 24/7?

---

## Resources

**Core Reading**
- [Apache Airflow Documentation](https://airflow.apache.org/docs/apache-airflow/stable/) — official docs covering DAGs, operators, scheduling, and deployment
- [dbt Documentation — ELT Concepts](https://docs.getdbt.com/docs/introduction) — the standard ELT transformation layer; explains how SQL models build on raw loaded data
- [Google Cloud — ETL vs. ELT](https://cloud.google.com/learn/what-is-etl) — concise explainer with cloud architecture context

**Deep Dives**
- [The Data Engineering Cookbook (Andreas Kretz)](https://github.com/andkret/Cookbook) — comprehensive open-source reference covering pipeline patterns, tools, and real-world architectures
- [Designing Data-Intensive Applications — Chapter 10: Batch Processing](https://dataintensive.net/) — Martin Kleppmann's authoritative treatment of pipeline design at scale

**Interactive Practice**
- [Astronomer — Learn Airflow](https://learn.astronomer.io/) — free interactive tutorials for building and deploying Airflow DAGs
- [Mode SQL Tutorial — Data Transformation](https://mode.com/sql-tutorial/) — hands-on SQL practice for the transformation logic that underpins ELT workflows

**Next in This Course**
- 📘 Module 10: Automating Data Pipelines with Airflow and Fivetran
