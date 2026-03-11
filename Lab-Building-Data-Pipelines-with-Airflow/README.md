# Lab: Building Data Pipelines with Airflow

**Module:** 9 — Data Pipelines and ETL Concepts
**Estimated Time:** 60 minutes
**Tools Required:** Apache Airflow (local install or Docker), Python 3.8+, pandas

---

## Overview

In this lab, you will build a working Apache Airflow DAG that extracts messy sales data from a CSV file, validates its quality, transforms it into a clean, analysis-ready format, and generates a revenue summary report. By orchestrating these steps as Airflow tasks, you will see firsthand how a pipeline is structured, scheduled, and monitored in a production-style environment.

---

## Learning Objectives

By completing this lab, you'll be able to:

- Build and configure an Airflow DAG with multiple dependent tasks connected using the `>>` operator
- Transform raw, messy CSV data into a clean, analysis-ready format using pandas inside a PythonOperator
- Monitor pipeline execution in the Airflow UI and inspect task logs to diagnose errors

---

## Setup

### Option A — Local Installation (Recommended)

```bash
# 1. Create and activate a virtual environment
python3 -m venv airflow-env
source airflow-env/bin/activate      # Windows: airflow-env\Scripts\activate

# 2. Set the Airflow home directory (choose any empty folder you like)
export AIRFLOW_HOME=~/airflow

# 3. Install Apache Airflow with constraints (ensures compatible dependency versions)
pip install "apache-airflow==2.8.1" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.10.txt"

# 4. Also install pandas — needed for the data transformation tasks
pip install pandas

# 5. Initialize the database (creates SQLite metadata store on first run)
airflow db init

# 6. Create an admin user for the web UI
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin

# 7. Copy the starter DAG into the dags/ folder
mkdir -p $AIRFLOW_HOME/dags
cp data/lab_starter.py $AIRFLOW_HOME/dags/sales_etl_pipeline.py
```

Open **two terminal tabs**, both with `AIRFLOW_HOME` exported:

```bash
# Tab 1 — start the web server
airflow webserver --port 8080

# Tab 2 — start the scheduler
airflow scheduler
```

Open your browser at **http://localhost:8080** and log in with `admin` / `admin`.

### Option B — Docker (No Local Install Required)

```bash
# 1. Download the official Airflow Docker Compose file
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml'

# 2. Create required directories
mkdir -p ./dags ./logs ./plugins

# 3. Copy the lab starter DAG
cp data/lab_starter.py ./dags/

# 4. Initialize and start all services
docker compose up airflow-init
docker compose up -d

# 5. Open http://localhost:8080 — default credentials are airflow / airflow
```

> ⚠️ **Note:** The Docker setup downloads approximately 1 GB of images. Allow 5–10 minutes on first run. If you are on a slow network, use the local installation instead.

---

## Part 1: Exploring the Raw Data

Before building the pipeline, understand what you are working with.

### Step 1.1 — Load the raw data

Open a Python shell or Jupyter notebook and run:

```python
import pandas as pd

# Load the raw sales CSV — keep all columns as strings to avoid type coercion
df = pd.read_csv("data/raw_sales.csv", dtype=str)

print(f"Shape: {df.shape}")
print(df.dtypes)
print(df.head(10))
```

### Step 1.2 — Identify quality issues

Run the following checks and note your findings in `outputs/my_answers.md`:

```python
# 1. Count null or empty customer_email values
null_emails = df["customer_email"].isnull().sum() + (df["customer_email"] == "").sum()
print(f"Null/empty emails: {null_emails}")

# 2. Count duplicate order_id values
dup_orders = df["order_id"].duplicated().sum()
print(f"Duplicate order IDs: {dup_orders}")

# 3. Inspect unique status values — look for inconsistencies
print("Unique statuses:", df["status"].unique())

# 4. Inspect unique region values — look for case and naming inconsistencies
print("Unique regions:", df["region"].unique())

# 5. Inspect the order_date column — look for mixed formats
print("Sample dates:", df["order_date"].sample(20).tolist())

# 6. Check for non-numeric values in quantity and unit_price
non_numeric_qty = pd.to_numeric(df["quantity"], errors="coerce").isnull().sum()
print(f"Non-numeric quantity values: {non_numeric_qty}")
```

> 🧠 **Key concept:** Real-world data is rarely clean when it arrives. Understanding the shape of your quality issues *before* writing transformation code is one of the most valuable habits a data engineer can build.

### Step 1.3 — Review the pipeline reference

Open `data/pipeline_reference.json` and review the `data_quality_checks` section. Match each issue you found above to a quality dimension (completeness, uniqueness, validity, consistency, timeliness).

---

## Part 2: Building Your Airflow DAG

Open `data/lab_starter.py` in your editor. You will implement 5 task functions.

### Step 2.1 — Configure the DAG

At the top of `lab_starter.py`:

1. Uncomment and set `RAW_DATA_PATH` to the absolute path of `raw_sales.csv` on your machine.
2. Set `SUMMARY_OUTPUT_PATH` to the absolute path of `outputs/summary_report.csv`.
3. In `default_args`, change the `owner` to your name.

### Step 2.2 — Task 1: `extract_raw_data`

Implement the function body:

```python
import pandas as pd

df = pd.read_csv(RAW_DATA_PATH, dtype=str)     # read all columns as strings
logging.info("Shape: %d rows × %d columns", df.shape[0], df.shape[1])
logging.info("Columns: %s", list(df.columns))

# Push to XCom — serialise as JSON string so Airflow can store it
context["ti"].xcom_push(key="raw_data", value=df.to_json(orient="records"))
context["ti"].xcom_push(key="raw_row_count", value=df.shape[0])

return {"rows": df.shape[0], "columns": df.shape[1]}
```

### Step 2.3 — Task 2: `validate_data_quality`

Pull the raw data from XCom, then check:

- `null_rate` = fraction of rows where `customer_email` is null or empty
- `dup_rate` = fraction of rows with a duplicate `order_id`

Raise a `ValueError` if either threshold is exceeded:

```python
raw_json = context["ti"].xcom_pull(task_ids="extract_raw_data", key="raw_data")
df = pd.read_json(raw_json, orient="records", dtype=False)

null_rate = (df["customer_email"].isnull().sum() + (df["customer_email"] == "").sum()) / len(df)
dup_rate  = df["order_id"].duplicated().sum() / len(df)

if null_rate > 0.10:
    raise ValueError(f"Null email rate {null_rate:.1%} exceeds 10% threshold.")
if dup_rate > 0.05:
    raise ValueError(f"Duplicate order_id rate {dup_rate:.1%} exceeds 5% threshold.")
```

> ⚠️ **Important:** Airflow marks a task as `FAILED` when it raises an uncaught exception, and downstream tasks will not run. This is the correct behavior for a quality gate.

### Step 2.4 — Task 3: `transform_data`

Apply these transformations in order:

1. **Standardize region** — strip whitespace, lowercase, map variants to title case (`"NORTH"` → `"North"`)
2. **Standardize status** — lowercase, map `"done"`/`"complete"` → `"completed"`
3. **Parse order_date** — use `pd.to_datetime(..., infer_datetime_format=True, errors="coerce")`; drop rows that fail to parse; drop future-dated rows
4. **Cast quantity** — `pd.to_numeric(..., errors="coerce")`; drop NaN rows
5. **Cast unit_price** — same approach
6. **Recalculate total_amount** — `df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)`
7. **Drop negatives** — remove rows where `quantity < 0` or `unit_price < 0`
8. **Deduplicate** — `drop_duplicates(subset=["order_id"], keep="first")`

Log how many rows were dropped at each step.

### Step 2.5 — Task 4: `generate_summary_report`

```python
clean_json = context["ti"].xcom_pull(task_ids="transform_data", key="clean_data")
df = pd.read_json(clean_json, orient="records", dtype=False)
df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")

summary = (
    df.groupby(["region", "category"])
    .agg(
        total_revenue   = ("total_amount", "sum"),
        order_count     = ("order_id",     "count"),
        avg_order_value = ("total_amount", "mean"),
    )
    .reset_index()
    .sort_values("total_revenue", ascending=False)
)

summary.to_csv(SUMMARY_OUTPUT_PATH, index=False)
context["ti"].xcom_push(key="summary_report", value=summary.to_json(orient="records"))
```

### Step 2.6 — Task 5: `log_pipeline_result`

Pull XCom values from all upstream tasks and log a formatted completion report showing raw row count, rows dropped, clean row count, and the top revenue-generating region-category pair.

### Step 2.7 — Complete the dependency chain

At the bottom of the DAG file, wire all tasks together:

```python
t_extract >> t_validate >> t_transform >> t_summary >> t_log
```

### Step 2.8 — Deploy and trigger

```bash
# Copy your updated DAG file to the dags/ folder
cp data/lab_starter.py $AIRFLOW_HOME/dags/sales_etl_pipeline.py
```

In the Airflow UI:
1. Toggle the `sales_etl_pipeline` DAG from **paused** to **active**.
2. Click **Trigger DAG** to start a manual run.
3. Click the run to open the **Graph View** and watch tasks turn green.

---

## Part 3: Monitoring and Reflection

### Step 3.1 — Inspect task logs

In the Airflow UI Graph View, click any task box, then select **Log**. Review the output for each task.

- What did `validate_data_quality` log about the data quality metrics?
- How many rows did `transform_data` drop at each step?
- What does the top region-category pair look like in the summary?

### Step 3.2 — Check the summary CSV

Open `outputs/summary_report.csv` in a spreadsheet tool or with pandas:

```python
summary = pd.read_csv("outputs/summary_report.csv")
print(summary.head(10).to_string(index=False))
```

### Step 3.3 — Answer reflection questions

Record your answers in `outputs/my_answers.md`:

1. Would you classify this pipeline as ETL or ELT? Justify your answer.
2. If the dataset were 100x larger, how would you change the architecture?
3. What additional data quality checks would strengthen this pipeline?

---

## Deliverables

Save your answers in `outputs/my_answers.md`:

- [ ] Completed Task 1: `extract_raw_data` — working code and logged output
- [ ] Completed Task 2: `validate_data_quality` — quality metrics table and threshold results
- [ ] Completed Task 3: `transform_data` — transformation summary with rows dropped per step
- [ ] Completed Task 4: `generate_summary_report` — top 5 region-category combinations table
- [ ] Completed Task 5: `log_pipeline_result` — pipeline completion report output
- [ ] Completed all three Part 3 reflection questions
- [ ] Completed the ETL vs. ELT reflection (3 questions)
- [ ] Completed the AI Reflection (3 questions)

---

## Stretch Goal (Optional)

Add a branching operator to route the pipeline to a **quarantine** task if validation finds more than 10% bad rows, instead of raising an error and failing the entire DAG.

```python
from airflow.operators.python import BranchPythonOperator

def route_after_validation(**context):
    """Return the task_id of the next task to run, based on validation results."""
    validation_json = context["ti"].xcom_pull(task_ids="validate_data_quality", key="validation_summary")
    validation = json.loads(validation_json)

    if validation["null_email_rate"] > 0.10 or validation["duplicate_rate"] > 0.05:
        return "quarantine_data"   # route to a quarantine task
    return "transform_data"        # route to the normal transform task

t_branch = BranchPythonOperator(
    task_id="route_after_validation",
    python_callable=route_after_validation,
    provide_context=True,
)

def quarantine_data(**context):
    """Log a warning and save the raw data to a quarantine location for manual review."""
    logging.warning("Data quality thresholds exceeded. Routing to quarantine.")
    # TODO: save raw data to outputs/quarantine.csv

t_quarantine = PythonOperator(
    task_id="quarantine_data",
    python_callable=quarantine_data,
    provide_context=True,
)

# Updated dependency chain with branching
t_extract >> t_validate >> t_branch
t_branch >> t_transform >> t_summary >> t_log
t_branch >> t_quarantine
```

> 💡 **Insight:** The `BranchPythonOperator` returns a `task_id` string (or list of task IDs). Any task not in the returned list is automatically set to `SKIPPED`, which keeps the DAG run in a success state rather than failing.
