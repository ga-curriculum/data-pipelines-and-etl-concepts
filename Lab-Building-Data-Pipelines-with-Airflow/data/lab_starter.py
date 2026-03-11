"""
lab_starter.py — Module 9: Data Pipelines and ETL Concepts
Lab: Building Data Pipelines with Airflow

This is your DAG starter file. Each function contains a TODO comment
describing what you need to implement. Work through each task in order.

Usage:
    1. Copy this file into your $AIRFLOW_HOME/dags/ directory.
    2. Start the Airflow web server and scheduler.
    3. Enable the DAG named 'sales_etl_pipeline' in the UI.
    4. Trigger a manual run and observe the task execution graph.
"""

# ---------------------------------------------------------------------------
# Imports
# ---------------------------------------------------------------------------
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import logging

# TODO (Task 1): Import pandas for data manipulation
# import pandas as pd

# TODO (Task 1): Set the path to the raw CSV file
# RAW_DATA_PATH = "/path/to/Lab-Building-Data-Pipelines-with-Airflow/data/raw_sales.csv"

# TODO (Task 4): Set the path for saving the summary report
# SUMMARY_OUTPUT_PATH = "/path/to/Lab-Building-Data-Pipelines-with-Airflow/outputs/summary_report.csv"

# ---------------------------------------------------------------------------
# Default arguments applied to all tasks in the DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "data-team",                # TODO (Task 2): Change to your name
    "depends_on_past": False,            # each run is independent
    "email_on_failure": False,           # set to True and add email to alert on failure
    "email_on_retry": False,
    "retries": 1,                        # TODO (Task 2): Try changing this to 2
    "retry_delay": timedelta(minutes=2), # wait 2 minutes before retrying a failed task
}

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="sales_etl_pipeline",         # unique identifier shown in the Airflow UI
    description="Extract, validate, transform, and summarise sales data",
    schedule_interval="@daily",          # TODO (Task 2): Try changing to a cron expression, e.g. "0 6 * * *"
    start_date=days_ago(1),              # run from yesterday so a backfill is triggered immediately
    catchup=False,                       # do not run missed historical intervals
    tags=["module-9", "etl", "sales"],   # tags appear in the Airflow UI for filtering
    default_args=default_args,
) as dag:

    # -----------------------------------------------------------------------
    # TASK 1 — Extract raw data
    # -----------------------------------------------------------------------
    def extract_raw_data(**context):
        """
        TODO (Task 1):
        1. Import pandas (or add the import at the top of the file).
        2. Read RAW_DATA_PATH into a DataFrame using pd.read_csv().
        3. Print (or log) the shape of the DataFrame: number of rows and columns.
        4. Print the first 5 rows using df.head().
        5. List all column names.
        6. Use context["ti"].xcom_push() to push the DataFrame as a JSON string
           so downstream tasks can access it. Key: "raw_data"
           Hint: df.to_json(orient="records")
        7. Return a dict with keys "rows" and "columns" containing the counts.
        """
        logging.info("Task 1: Extracting raw data...")
        # TODO: implement here
        pass

    # -----------------------------------------------------------------------
    # TASK 2 — Validate data quality
    # -----------------------------------------------------------------------
    def validate_data_quality(**context):
        """
        TODO (Task 2):
        1. Pull the raw JSON string from XCom using context["ti"].xcom_pull().
           Key: "raw_data", task_ids: "extract_raw_data"
        2. Reconstruct the DataFrame using pd.read_json().
        3. Calculate the following quality metrics:
           a. null_rate: percentage of rows where customer_email is empty/null
           b. duplicate_rate: percentage of rows with a duplicate order_id
           c. negative_count: rows where unit_price < 0 or quantity < 0
              (skip non-numeric quantity values for now)
        4. Log each metric with a clear message.
        5. If null_rate > 10% OR duplicate_rate > 5%, raise a ValueError
           with a descriptive message. This will mark the task as FAILED
           and prevent downstream tasks from running.
        6. Push a validation summary dict to XCom. Key: "validation_summary"
        """
        logging.info("Task 2: Validating data quality...")
        # TODO: implement here
        pass

    # -----------------------------------------------------------------------
    # TASK 3 — Transform data
    # -----------------------------------------------------------------------
    def transform_data(**context):
        """
        TODO (Task 3):
        1. Pull the raw JSON string from XCom (same as Task 2).
        2. Reconstruct the DataFrame.
        3. Apply the following transformations:
           a. Standardize region: strip whitespace, convert to title case
              e.g. "NORTH", "north", "Northern Region" → "North"
              Hint: use str.strip().str.title() then map known variants
           b. Standardize status: lowercase, map aliases
              e.g. "COMPLETED", "Complete", "done" → "completed"
              e.g. "PENDING", "CANCELLED", "REFUNDED" (just lowercase them)
           c. Standardize order_date: parse multiple formats to YYYY-MM-DD
              Hint: pd.to_datetime(df["order_date"], infer_datetime_format=True)
           d. Cast quantity to numeric: use pd.to_numeric(errors="coerce")
              Rows that cannot be converted will become NaN — drop these rows.
           e. Cast unit_price to numeric in the same way.
           f. Recalculate total_amount = quantity * unit_price (overwrite column)
           g. Drop rows where unit_price < 0 or quantity < 0.
           h. Drop rows where order_date is in the future (> today).
        4. Log how many rows were dropped at each step.
        5. Push the cleaned DataFrame as JSON to XCom. Key: "clean_data"
        6. Push the count of dropped rows to XCom. Key: "rows_dropped"
        """
        logging.info("Task 3: Transforming data...")
        # TODO: implement here
        pass

    # -----------------------------------------------------------------------
    # TASK 4 — Generate summary report
    # -----------------------------------------------------------------------
    def generate_summary_report(**context):
        """
        TODO (Task 4):
        1. Pull the clean JSON DataFrame from XCom.
           Key: "clean_data", task_ids: "transform_data"
        2. Group by region and category.
        3. For each group, calculate:
           - total_revenue: sum of total_amount
           - order_count: count of order_id
           - avg_order_value: mean of total_amount
        4. Sort the result by total_revenue descending.
        5. Log the top 5 region-category combinations.
        6. Save the summary DataFrame to SUMMARY_OUTPUT_PATH as a CSV file.
        7. Push the summary as JSON to XCom. Key: "summary_report"
        """
        logging.info("Task 4: Generating summary report...")
        # TODO: implement here
        pass

    # -----------------------------------------------------------------------
    # TASK 5 — Log pipeline result
    # -----------------------------------------------------------------------
    def log_pipeline_result(**context):
        """
        TODO (Task 5):
        1. Pull all relevant XCom values from upstream tasks:
           - "validation_summary" from validate_data_quality
           - "rows_dropped" from transform_data
           - "summary_report" from generate_summary_report
        2. Log a formatted pipeline completion report including:
           - Execution timestamp (use datetime.now())
           - Total rows in raw data
           - Total rows dropped during transformation
           - Total rows in clean output
           - Top region by total revenue
           - Top category by total revenue
        3. Log a success message: "Pipeline completed successfully."
        """
        logging.info("Task 5: Logging pipeline result...")
        # TODO: implement here
        pass

    # -----------------------------------------------------------------------
    # Task instances — wrap each function in a PythonOperator
    # -----------------------------------------------------------------------
    t_extract = PythonOperator(
        task_id="extract_raw_data",
        python_callable=extract_raw_data,
        provide_context=True,  # passes the Airflow context dict (including 'ti') to the function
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

    # -----------------------------------------------------------------------
    # Task dependencies — define execution order using >> (bitshift operator)
    # -----------------------------------------------------------------------
    # TODO (Task 2): Wire up the full dependency chain so tasks run in order:
    # extract → validate → transform → generate_summary → log_result
    t_extract >> t_validate  # TODO: complete the rest of the chain
