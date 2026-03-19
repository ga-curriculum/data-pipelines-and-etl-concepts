# Lab Answers: Building Data Pipelines with Airflow

**Name:**
**Date:**
**Module:** 9 — Data Pipelines and ETL Concepts

---

## Task 1 — Extract Raw Data

**Code:**
```python
# paste your code here
```

**Output / Result:**
```
-- paste the logged shape and column list here
```

**What did you observe about the raw data?**

---

## Task 2 — Configure the DAG

**What schedule_interval did you use and why?**

**What retry settings did you choose?**

**Completed dependency chain:**
```python
# paste your >> chain here
```

---

## Task 3 — Validate Data Quality

**Code:**
```python
# paste your validate_data_quality function here
```

**Validation metrics found:**

| Metric | Count | Percentage |
|--------|-------|------------|
| Null/empty customer_email | | |
| Duplicate order_id | | |
| Negative price or quantity | | |

**Did the pipeline fail? If so, why?**

---

## Task 4 — Transform Data

**Code:**
```python
# paste your transform_data function here
```

**Transformation summary:**

| Step | Rows Dropped | Reason |
|------|-------------|--------|
| Unparseable dates | | |
| Future-dated rows | | |
| Non-numeric quantity | | |
| Non-numeric price | | |
| Negative values | | |
| Duplicate order IDs | | |
| **Total dropped** | | |

**Final clean row count:**

---

## Task 5 — Generate Summary Report

**Code:**
```python
# paste your generate_summary_report function here
```

**Top 5 region-category combinations by revenue:**

| Region | Category | Total Revenue | Order Count | Avg Order Value |
|--------|----------|--------------|-------------|----------------|
| | | | | |
| | | | | |
| | | | | |
| | | | | |
| | | | | |

---

## Task 6 — Log Pipeline Result

**Code:**
```python
# paste your log_pipeline_result function here
```

**Paste your pipeline completion report output:**
```
-- paste here
```

---

## Task 7 — Run the DAG in Airflow UI

**What URL did you use to access the Airflow web server?**

**Screenshot or description of the DAG graph view:**

**Were all tasks green (success)? If not, which failed and why?**

---

## Task 8 — Inspect Task Logs

**What did the logs for `validate_data_quality` show?**

**What did the logs for `transform_data` show?**

**Were there any unexpected warnings or errors?**

---

## Task 9 — Explore the Summary CSV

**Where was the file saved?**

**Paste the first 10 rows of summary_report.csv:**
```
-- paste here
```

**Which region generated the most revenue overall? Does this surprise you?**

---

## Task 10 — Reflection on Pipeline Design

**If you had to schedule this pipeline in production, what interval would you use?**

**What additional data quality checks would you add beyond what the starter file provides?**

**What would you change about the transformation logic?**

---

## Part 2 — ETL vs. ELT Reflection

**Q1: Based on what you built today, would you classify this pipeline as ETL or ELT? Explain your reasoning.**

**Q2: If the sales data were 100x larger and stored in BigQuery, how would you redesign the pipeline? Would you still use pandas, or switch to a different tool?**

**Q3: What are the main trade-offs you see between transforming data in Python (before loading) vs. transforming it inside the warehouse using SQL?**

---

## AI Reflection

Use an AI assistant of your choice and ask:

> *"What are the most common ETL pipeline failures in production ML systems, and how do you prevent them? Focus specifically on failures that cause silent model degradation — situations where the pipeline succeeds but the model's performance degrades."*

**Summarize the AI's response in your own words (3–5 sentences):**

> Your summary:

**Did the AI mention data drift? How did it describe the concept compared to what you read in this module?**

> Your answer:

**What would you add to the AI's answer based on what you built in this lab?**

> Your answer:

---

## Final Reflection

**Q1: What was the most challenging part of building the Airflow DAG, and how did you solve it?**

**Q2: How would you explain the concept of a DAG to a colleague who has never used Airflow?**

**Q3: In Module 10, you will automate pipelines with Airflow and Fivetran at scale. Based on today's lab, what questions do you have going into that session?**
