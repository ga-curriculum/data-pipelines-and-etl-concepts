"""
lab_solution.py — Module 9: Data Pipelines and ETL Concepts
Lab: Building Data Pipelines with Airflow

INSTRUCTOR USE ONLY — do not distribute to learners before the lab is complete.

Complete working Airflow DAG with all 5 task functions implemented.
Reads raw_sales.csv, validates data quality, transforms the data,
generates a summary report, and logs the pipeline result.
"""

# ---------------------------------------------------------------------------
# Imports
# ---------------------------------------------------------------------------
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import pandas as pd
import logging
import os
import json

# ---------------------------------------------------------------------------
# Configuration — update paths for your environment
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # Lab root
RAW_DATA_PATH     = os.path.join(BASE_DIR, "data", "raw_sales.csv")
SUMMARY_OUTPUT_PATH = os.path.join(BASE_DIR, "outputs", "summary_report.csv")

# ---------------------------------------------------------------------------
# Default arguments
# ---------------------------------------------------------------------------
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="sales_etl_pipeline_solution",
    description="Complete solution: Extract, validate, transform, and summarize sales data",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["module-9", "etl", "sales", "solution"],
    default_args=default_args,
) as dag:

    # -----------------------------------------------------------------------
    # TASK 1 — Extract raw data
    # -----------------------------------------------------------------------
    def extract_raw_data(**context):
        """
        Read raw_sales.csv into a DataFrame, log basic stats,
        and push the data to XCom for downstream tasks.
        """
        logging.info("Task 1: Extracting raw data from %s", RAW_DATA_PATH)

        # Read the CSV — keep all columns as strings initially to avoid type coercion
        df = pd.read_csv(RAW_DATA_PATH, dtype=str)

        # Log basic shape and column info
        logging.info("Raw data shape: %d rows × %d columns", df.shape[0], df.shape[1])
        logging.info("Columns: %s", list(df.columns))
        logging.info("First 5 rows:\n%s", df.head().to_string())

        # Push serialized DataFrame to XCom so downstream tasks can access it
        context["ti"].xcom_push(key="raw_data", value=df.to_json(orient="records"))
        context["ti"].xcom_push(key="raw_row_count", value=df.shape[0])

        return {"rows": df.shape[0], "columns": df.shape[1]}

    # -----------------------------------------------------------------------
    # TASK 2 — Validate data quality
    # -----------------------------------------------------------------------
    def validate_data_quality(**context):
        """
        Check for null emails, duplicate order IDs, and negative values.
        Raise ValueError if thresholds are exceeded to halt the pipeline.
        """
        logging.info("Task 2: Validating data quality...")

        # Pull raw data from XCom
        raw_json = context["ti"].xcom_pull(task_ids="extract_raw_data", key="raw_data")
        df = pd.read_json(raw_json, orient="records", dtype=False)

        total_rows = len(df)

        # --- Completeness: null or empty customer_email ---
        null_email_count = df["customer_email"].isnull().sum() + (df["customer_email"] == "").sum()
        null_rate = null_email_count / total_rows
        logging.info("Null/empty customer_email: %d rows (%.1f%%)", null_email_count, null_rate * 100)

        # --- Uniqueness: duplicate order_id ---
        dup_count = df["order_id"].duplicated().sum()
        dup_rate  = dup_count / total_rows
        logging.info("Duplicate order_id: %d rows (%.1f%%)", dup_count, dup_rate * 100)

        # --- Validity: negative unit_price or quantity (numeric rows only) ---
        # Convert to numeric; coerce errors to NaN so we skip non-numeric quantity strings
        price_numeric = pd.to_numeric(df["unit_price"], errors="coerce")
        qty_numeric   = pd.to_numeric(df["quantity"],   errors="coerce")
        negative_count = ((price_numeric < 0) | (qty_numeric < 0)).sum()
        logging.info("Rows with negative price or quantity: %d", negative_count)

        # --- Quality threshold checks ---
        if null_rate > 0.10:
            raise ValueError(
                f"Data quality check FAILED: null email rate {null_rate:.1%} exceeds 10% threshold."
            )
        if dup_rate > 0.05:
            raise ValueError(
                f"Data quality check FAILED: duplicate order_id rate {dup_rate:.1%} exceeds 5% threshold."
            )

        logging.info("All quality thresholds passed.")

        # Push validation summary for the final reporting task
        summary = {
            "total_rows":        total_rows,
            "null_email_count":  int(null_email_count),
            "null_email_rate":   round(null_rate, 4),
            "duplicate_count":   int(dup_count),
            "duplicate_rate":    round(dup_rate, 4),
            "negative_count":    int(negative_count),
        }
        context["ti"].xcom_push(key="validation_summary", value=json.dumps(summary))
        return summary

    # -----------------------------------------------------------------------
    # TASK 3 — Transform data
    # -----------------------------------------------------------------------
    def transform_data(**context):
        """
        Standardize region names, status values, and date formats.
        Cast numeric columns, recalculate total_amount, and drop unfixable rows.
        """
        logging.info("Task 3: Transforming data...")

        raw_json = context["ti"].xcom_pull(task_ids="extract_raw_data", key="raw_data")
        df = pd.read_json(raw_json, orient="records", dtype=False)
        original_count = len(df)
        rows_dropped = 0

        # --- 3a. Standardize region ---
        # Strip whitespace, map known variants to canonical title-case values
        region_map = {
            "north":           "North",
            "northern region": "North",
            "south":           "South",
            "southern region": "South",
            "east":            "East",
            "eastern region":  "East",
            "west":            "West",
            "western region":  "West",
        }
        df["region"] = (
            df["region"].astype(str).str.strip().str.lower()
            .map(lambda v: region_map.get(v, v.title()))
        )
        logging.info("Region standardization complete. Unique values: %s", df["region"].unique().tolist())

        # --- 3b. Standardize status ---
        status_map = {
            "complete":   "completed",
            "done":       "completed",
            "finished":   "completed",
        }
        df["status"] = (
            df["status"].astype(str).str.strip().str.lower()
            .map(lambda v: status_map.get(v, v))  # map aliases; others remain lowercased
        )
        logging.info("Status standardization complete. Unique values: %s", df["status"].unique().tolist())

        # --- 3c. Standardize order_date to YYYY-MM-DD ---
        df["order_date"] = pd.to_datetime(df["order_date"], infer_datetime_format=True, errors="coerce")
        bad_date_count = df["order_date"].isnull().sum()
        if bad_date_count > 0:
            logging.warning("Dropping %d rows with unparseable order_date.", bad_date_count)
            df = df.dropna(subset=["order_date"])
            rows_dropped += bad_date_count

        # Drop future-dated rows (order_date beyond today)
        today = pd.Timestamp.today().normalize()
        future_mask = df["order_date"] > today
        future_count = future_mask.sum()
        if future_count > 0:
            logging.warning("Dropping %d rows with future order_date.", future_count)
            df = df[~future_mask]
            rows_dropped += future_count

        # Format as string YYYY-MM-DD for export
        df["order_date"] = df["order_date"].dt.strftime("%Y-%m-%d")

        # --- 3d. Cast quantity to numeric ---
        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
        bad_qty = df["quantity"].isnull().sum()
        if bad_qty > 0:
            logging.warning("Dropping %d rows with non-numeric quantity.", bad_qty)
            df = df.dropna(subset=["quantity"])
            rows_dropped += bad_qty

        # --- 3e. Cast unit_price to numeric ---
        df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
        bad_price = df["unit_price"].isnull().sum()
        if bad_price > 0:
            logging.warning("Dropping %d rows with non-numeric unit_price.", bad_price)
            df = df.dropna(subset=["unit_price"])
            rows_dropped += bad_price

        # --- 3f. Recalculate total_amount ---
        df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)
        logging.info("Recalculated total_amount for all remaining rows.")

        # --- 3g. Drop rows with negative quantity or price ---
        neg_mask = (df["quantity"] < 0) | (df["unit_price"] < 0)
        neg_count = neg_mask.sum()
        if neg_count > 0:
            logging.warning("Dropping %d rows with negative quantity or price.", neg_count)
            df = df[~neg_mask]
            rows_dropped += neg_count

        # --- 3h. Drop duplicate order_ids (keep first occurrence) ---
        dup_count = df.duplicated(subset=["order_id"]).sum()
        if dup_count > 0:
            logging.warning("Dropping %d duplicate order_id rows.", dup_count)
            df = df.drop_duplicates(subset=["order_id"], keep="first")
            rows_dropped += dup_count

        logging.info(
            "Transformation complete. Original: %d rows. Kept: %d rows. Dropped: %d rows.",
            original_count, len(df), rows_dropped
        )

        # Push clean data and drop count to XCom
        context["ti"].xcom_push(key="clean_data",   value=df.to_json(orient="records"))
        context["ti"].xcom_push(key="rows_dropped",  value=int(rows_dropped))
        context["ti"].xcom_push(key="clean_row_count", value=len(df))

        return {"rows_kept": len(df), "rows_dropped": int(rows_dropped)}

    # -----------------------------------------------------------------------
    # TASK 4 — Generate summary report
    # -----------------------------------------------------------------------
    def generate_summary_report(**context):
        """
        Group cleaned data by region and category.
        Compute total revenue, order count, and average order value.
        Save result to CSV and push to XCom.
        """
        logging.info("Task 4: Generating summary report...")

        clean_json = context["ti"].xcom_pull(task_ids="transform_data", key="clean_data")
        df = pd.read_json(clean_json, orient="records", dtype=False)

        # Ensure numeric types for aggregation
        df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce")

        # Group and aggregate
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

        # Round for readability
        summary["total_revenue"]   = summary["total_revenue"].round(2)
        summary["avg_order_value"] = summary["avg_order_value"].round(2)

        # Log top 5 region-category combinations
        logging.info("Top 5 region-category combinations by revenue:\n%s",
                     summary.head(5).to_string(index=False))

        # Save to CSV output
        os.makedirs(os.path.dirname(SUMMARY_OUTPUT_PATH), exist_ok=True)
        summary.to_csv(SUMMARY_OUTPUT_PATH, index=False)
        logging.info("Summary report saved to %s", SUMMARY_OUTPUT_PATH)

        # Push to XCom for the logging task
        context["ti"].xcom_push(key="summary_report", value=summary.to_json(orient="records"))

        return {"top_region": summary.iloc[0]["region"], "top_category": summary.iloc[0]["category"]}

    # -----------------------------------------------------------------------
    # TASK 5 — Log pipeline result
    # -----------------------------------------------------------------------
    def log_pipeline_result(**context):
        """
        Pull stats from all upstream tasks and log a formatted
        pipeline completion report.
        """
        logging.info("Task 5: Logging final pipeline result...")

        # Pull XCom values
        validation_json = context["ti"].xcom_pull(task_ids="validate_data_quality", key="validation_summary")
        validation      = json.loads(validation_json) if validation_json else {}

        rows_dropped    = context["ti"].xcom_pull(task_ids="transform_data", key="rows_dropped") or 0
        clean_count     = context["ti"].xcom_pull(task_ids="transform_data",  key="clean_row_count") or 0
        raw_count       = context["ti"].xcom_pull(task_ids="extract_raw_data", key="raw_row_count") or 0

        summary_json    = context["ti"].xcom_pull(task_ids="generate_summary_report", key="summary_report")
        summary_df      = pd.read_json(summary_json, orient="records") if summary_json else pd.DataFrame()

        top_region   = summary_df.iloc[0]["region"]   if not summary_df.empty else "N/A"
        top_category = summary_df.iloc[0]["category"] if not summary_df.empty else "N/A"
        top_revenue  = summary_df.iloc[0]["total_revenue"] if not summary_df.empty else 0

        report = f"""
========================================
  PIPELINE COMPLETION REPORT
  Timestamp : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
========================================
  Raw rows extracted  : {raw_count}
  Rows dropped        : {rows_dropped}
  Clean rows output   : {clean_count}
  Null email rate     : {validation.get('null_email_rate', 'N/A')}
  Duplicate rate      : {validation.get('duplicate_rate', 'N/A')}
  Top region          : {top_region}
  Top category        : {top_category}
  Top group revenue   : ${top_revenue:,.2f}
  Summary saved to    : {SUMMARY_OUTPUT_PATH}
========================================
  Pipeline completed successfully.
========================================"""

        logging.info(report)
        return {"status": "success", "clean_rows": clean_count}

    # -----------------------------------------------------------------------
    # Task instances
    # -----------------------------------------------------------------------
    t_extract = PythonOperator(
        task_id="extract_raw_data",
        python_callable=extract_raw_data,
        provide_context=True,
    )

    t_validate = PythonOperator(
        task_id="validate_data_quality",
        python_callable=validate_data_quality,
        provide_context=True,
    )

    t_transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        provide_context=True,
    )

    t_summary = PythonOperator(
        task_id="generate_summary_report",
        python_callable=generate_summary_report,
        provide_context=True,
    )

    t_log = PythonOperator(
        task_id="log_pipeline_result",
        python_callable=log_pipeline_result,
        provide_context=True,
    )

    # Task dependency chain — linear sequence
    t_extract >> t_validate >> t_transform >> t_summary >> t_log
