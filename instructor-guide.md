# Instructor Guide — Module 9: Data Pipelines and ETL Concepts

---

## Session Overview

| Item | Detail |
|------|--------|
| Duration | 120 minutes |
| Format | Instruction + Lab |
| Tools | Apache Airflow, Python 3.8+, pandas |
| Difficulty | Intermediate |
| Week / Class | Week 5, Class 9 |
| Competency | Creating Scalable Data Warehouses and Systems |

---

## Timing Breakdown

| Time | Activity |
|------|----------|
| 0:00 – 0:05 | Welcome, module framing, and agenda overview |
| 0:05 – 0:25 | Microlesson 1: ETL vs. ELT — what the patterns are, when to use each, the ETL/ELT decision flowchart |
| 0:25 – 0:30 | Follow-Along 1: Walk through the plain Python ETL script (no Airflow), live-code if time allows |
| 0:30 – 0:55 | Microlesson 2: Apache Airflow — DAGs, operators, XCom, scheduling; walk through the minimal DAG example |
| 0:55 – 1:00 | Follow-Along 2: Open the Airflow UI together; show a running DAG, Graph View, and task logs |
| 1:00 – 1:10 | Microlesson 3: Data quality dimensions; validation and transformation patterns; assertion-based testing |
| 1:10 – 1:15 | Lab introduction: walk through the lab README, show raw_sales.csv quality issues briefly |
| 1:15 – 2:00 | Lab: Building Data Pipelines with Airflow |
| 1:55 – 2:00 | Debrief — ask 2–3 learners to share their top/bottom region from summary_report.csv; preview Module 10 |

---

## Key Concepts to Emphasize

1. **ETL vs. ELT is an architectural choice, not a technical constraint.** The decision depends on where compute is cheap (external server vs. cloud warehouse), data sensitivity requirements, and the complexity of transformation logic. Neither pattern is universally better.

2. **Airflow orchestrates — it does not move data.** A common misconception is that Airflow is a data transfer tool. It is a scheduler and dependency manager. The actual data work happens inside the Python functions (or SQL queries, or bash scripts) that Airflow calls.

3. **XCom is for small metadata, not large DataFrames.** XCom is backed by Airflow's metadata database. Pushing entire DataFrames via XCom works in a lab setting but is an anti-pattern in production. In the real world, tasks would write intermediate data to a file system or object store (S3, GCS) and pass only the file path via XCom.

4. **Data quality gates should fail loudly.** Raising a `ValueError` in a task is correct behavior — it marks the task as FAILED, stops downstream tasks, and surfaces the issue in the UI. Silent failures that pass bad data downstream are far more damaging.

5. **Test transformation functions independently before DAG integration.** Functions that work correctly in isolation will work correctly when Airflow calls them. Writing unit tests for transformation logic — even simple assertions — is a production-grade habit worth introducing early.

---

## Common Misconceptions

**1. "Airflow is like a cron job."**
Airflow does use cron-style scheduling, but it adds critical features that a raw cron job cannot provide: dependency management between tasks, automatic retries, a visual monitoring UI, execution history, XCom for inter-task communication, and centralized credential management. Emphasize that cron jobs have no concept of "this task depends on that task completing successfully first."

**2. "ELT means you never need to clean data."**
ELT moves transformation inside the warehouse, but it does not eliminate the need for data quality work. Raw data still needs to be validated, deduped, and modeled before it is suitable for analytics. The difference is that those transformations are expressed in SQL (often managed by dbt) rather than Python on an external server.

**3. "XCom can pass any Python object between tasks."**
Airflow XCom stores values in its metadata database (SQLite or PostgreSQL). It is designed for small objects — row counts, status flags, file paths, short JSON strings. Passing a 500-row DataFrame works in the lab but will cause memory and storage issues at scale. Production pipelines write intermediate data to object storage and pass only the URI.

---

## Discussion Prompts

**Prompt 1 (after Microlesson 1 — ETL vs. ELT):**
"Imagine you are the data engineer at a healthcare company. Patient records contain names, dates of birth, and diagnoses. The analytics team needs clean, aggregated data for reporting — but the legal team says PII must never appear in the warehouse in raw form. Would you design this as ETL or ELT? What would the transformation step look like?"

*Expected discussion points:* ETL is the safer default when data must be masked/de-identified *before* entering the warehouse. The transform step would apply pseudonymization or aggregation before load. ELT is riskier unless raw tables are locked to a very small set of roles.

**Prompt 2 (after Microlesson 2 — Airflow):**
"A colleague suggests: 'Why not just run all five pipeline steps as a single Python script on a nightly cron job? It's simpler and we don't need to install Airflow.' When is this colleague right, and when are they wrong?"

*Expected discussion points:* For very small, simple, one-step pipelines with no dependencies, a cron script is reasonable. As pipelines grow — more steps, conditional logic, retries needed, multiple engineers, audit requirements — the cron approach breaks down. Airflow adds value when you need observability, dependency management, and reliable failure handling.

---

## Notes

### Airflow Setup Complexity

Airflow installation can frustrate learners, particularly on Windows machines. Set expectations clearly at the start of class:

- **Recommended for most learners:** Local Python install using the pip constraint file (see Lab Setup section). This works well on macOS and Linux.
- **Windows learners:** Direct Airflow installation on native Windows is not officially supported. Direct them to WSL2 (Windows Subsystem for Linux) or the Docker Compose option.
- **Fallback for all learners:** The Docker Compose option works cross-platform but requires Docker Desktop and approximately 1 GB of download on first run. If the network is slow, pre-pull the image before class: `docker pull apache/airflow:2.8.1`.

### Pre-Class Checklist

- [ ] Verify that Python 3.8+ is installed on all lab machines
- [ ] If using Docker: pre-pull the Airflow image (`docker pull apache/airflow:2.8.1`)
- [ ] If using local install: verify that `pip install apache-airflow==2.8.1` completes without errors in your environment
- [ ] Ensure all learners have the `raw_sales.csv` file and can open it
- [ ] Confirm that port 8080 is not blocked by firewall rules

### Running the Lab Without a Full Airflow Install

If Airflow setup issues consume too much time, learners can still complete the core pipeline logic by running the functions directly from a Python script or Jupyter notebook (skipping the DAG wrapper). The transformation and validation logic is the core learning — Airflow is the delivery mechanism. Tell learners: "Even without the Airflow UI, you are still building and testing real ETL code."

### Debrief Tip

When debriefing the lab, ask learners to share the `summary_report.csv` output from their runs. Because `raw_sales.csv` is the same for everyone, the top revenue region-category combination should be consistent across the class — this makes for a good cross-check and opens a discussion about why aggregated clean data looks different from what you expected when you first looked at the raw file.

### Connecting to the Broader Course

This module sits between cloud data warehousing (Modules 7–8) and pipeline automation at scale (Module 10). Explicitly connect the dots:
- Modules 7–8 taught learners *where* data lives in the cloud (BigQuery, Snowflake).
- Module 9 teaches *how data gets there* in a reliable, repeatable way.
- Module 10 will show how to make these pipelines production-grade — with retries, alerts, multi-environment deployments, and managed connectors like Fivetran.
