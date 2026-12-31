# Retail SCD Type 2 Medallion Pipeline

This project demonstrates a small end-to-end retail data pipeline using Databricks Medallion Architecture. It starts with customer-change and order-line CSV files, processes them through Bronze, Silver, and Gold Delta tables, and prepares a dimensional model for Power BI.

The pipeline preserves source rows in Bronze, validates and types records in Silver, and builds a Gold star schema. The customer dimension uses SCD Type 2 so an order keeps the customer attributes that were true when the order happened. The repository contains the single simplified Databricks notebook, fictional sample inputs, layer snapshots, architecture notes, and a walkthrough.

**Current status:** The single notebook and saved Databricks Job have both run successfully in Databricks Free Edition. The [latest successful Job run](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205/runs/1123398999681168?o=7474654531567302) is available in the workspace. The job is manually triggered and has an on-failure email notification configured. Bronze, Silver, quarantine, and Gold table snapshots are committed below. The Power BI report is the remaining project deliverable.

---

## Table of contents

1. [What this project demonstrates](#1-what-this-project-demonstrates)
2. [Business scenario](#2-business-scenario)
3. [What gets validated](#3-what-gets-validated)
4. [Architecture](#4-architecture)
5. [Technology stack](#5-technology-stack)
6. [Repository layout](#6-repository-layout)
7. [Sample datasets](#7-sample-datasets)
8. [Configuration and secrets](#8-configuration-and-secrets)
9. [Prerequisites and setup](#9-prerequisites-and-setup)
10. [How to run Phase 1](#10-how-to-run-phase-1)
11. [Sample results](#11-sample-results)
12. [How to debug](#12-how-to-debug)
13. [Coding standards](#13-coding-standards)
14. [Delivery roadmap](#14-delivery-roadmap)
15. [How to explain this in an interview](#15-how-to-explain-this-in-an-interview)

---

## 1. What this project demonstrates

| Role | What you can show |
|---|---|
| Data Engineer | Bronze, Silver, and Gold layers in Databricks; Delta tables; a small repeatable batch pipeline |
| Data Quality Engineer | Required-field checks, timestamp and number parsing, quarantine tables, and row-count reconciliation |
| Analytics Engineer | Star schema with customer, product, date, and order-line fact tables |
| SQL Developer | SCD Type 2 history, deterministic customer keys, and point-in-time fact joins |
| BI Developer | A Power BI-ready Gold model and report ideas; the report itself is a next step |

Design rules used throughout:

- **Make each layer easy to inspect.** Bronze keeps the source values; Silver cleans and types them; Gold serves dimensions and facts.
- **Keep the sample small and repeatable.** The two input files have seven customer events and six order lines.
- **Preserve the customer state at the time of sale.** The fact uses the customer version valid at `ORDER_TS`.
- **Keep the demo honest.** The Databricks Job and failure notification configuration are live. The job has no recurring schedule, the notification email has not been exercised with a failed run, and no Power BI report has been built yet.
- **Keep credentials out of GitHub.** This project contains no passwords, tokens, or account secrets.

## 2. Business scenario

A retailer receives customer updates over time. If a customer moves or changes segment, a report should show the new information for future orders while retaining the old information for earlier orders.

The sample starts customer 1001 in Austin in the Standard segment on January 2, 2025. On February 10, the customer moves to Boston and changes to Premium. An order on January 15 should use the Austin/Standard version; an order on February 18 should use Boston/Premium.

The pipeline also receives order-line data. The Gold fact table stores one row per order line, its sales amount, and the dimension keys needed to analyze sales by customer, product, and date.

## 3. What gets validated

### Customer changes

- `event_id`, `customer_id`, `customer_name`, and a parseable `effective_ts` must be present.
- Text fields are trimmed and timestamps are converted to timestamp types in the notebook.
- The notebook drops duplicate customer events by `event_id`.
- Invalid records are written to `quarantine_customer_changes` with a reason.

### Order lines

- `order_line_id`, `order_ts`, `customer_id`, and `product_id` must be present.
- `quantity` must parse as an integer greater than zero.
- `unit_price` must parse as a decimal and cannot be negative.
- The notebook drops duplicate order lines by `order_line_id`.
- Invalid records are written to `quarantine_order_lines` with a reason.

### Gold model

- Customer versions are ordered by their effective timestamp; the next version closes the previous one.
- The last version for each customer is marked current.
- Each fact line is matched to the customer version whose date range contains the order timestamp.
- Product and date keys are present for the sample orders.
- The row counts and gross sales total can be reconciled to the source sample.

The sample has no intentionally bad records, so both quarantine tables have zero rows. Duplicate removal is part of the single Python notebook.

## 4. Architecture

```mermaid
flowchart LR
    A[Customer changes and order CSVs] --> V[Unity Catalog volume]
    J[Databricks Job<br/>manual Run now] --> N[One simplified Python notebook]
    V --> N
    N --> B
    V --> B[Databricks Bronze Delta<br/>Source values + ingestion time]
    B --> S[Databricks Silver Delta<br/>Typed + cleaned + deduplicated]
    S --> Q[Quarantine tables]
    S --> C[Gold DIM_CUSTOMER<br/>SCD Type 2]
    S --> P[Gold DIM_PRODUCT]
    S --> D[Gold DIM_DATE]
    C --> F[Gold FACT_ORDER_LINE<br/>Point-in-time customer join]
    P --> F
    D --> F
    F --> BI[Power BI report]
    J -. on failure .-> ALERT[Databricks email notification]
    C -. optional manual load .-> SF[Snowflake extension]
```

The active flow is **CSV → Databricks Job → one notebook → Bronze → Silver → Gold → Power BI**. The Power BI report is not built yet. Snowflake is not part of the active flow; the repository keeps its SQL as an optional manual extension. ADF is not used in this version.

## 5. Technology stack

| Technology | Use in this project | Status |
|---|---|---|
| Databricks Free Edition | Serverless notebook execution and a manually triggered Job | Used |
| Apache Spark / PySpark | Read, clean, type, and transform the sample data | Notebook source included |
| Delta Lake | Persist Bronze, Silver, quarantine, and Gold tables | Used in Databricks |
| SQL | Define transformations, SCD2 history, and review results | Used |
| GitHub | Store source, code, documentation, and CSV layer snapshots | Used: [Aidenzfall/retail-scd2-medallion-pipeline](https://github.com/Aidenzfall/retail-scd2-medallion-pipeline) |
| Power BI | Reporting layer over Gold | Not built yet |
| Snowflake | Optional manual downstream extension | SQL files included; not used in current run |
| Databricks Jobs | Run the single notebook and notify on failure | Configured; manual runs, no schedule |

## 6. Repository layout

```text
.
├── README.md
├── data/
│   ├── customer_changes.csv
│   ├── order_lines.csv
│   ├── bronze/
│   │   ├── bronze_customer_changes.csv
│   │   └── bronze_order_lines.csv
│   ├── silver/
│   │   ├── silver_customer_changes.csv
│   │   └── silver_order_lines.csv
│   └── gold/
│       ├── gold_dim_customer.csv
│       ├── gold_dim_date.csv
│       ├── gold_dim_product.csv
│       └── gold_fact_order_line.csv
├── databricks/
│   └── 01_medallion_pipeline.py
├── docs/
│   ├── architecture-and-orchestration.md
│   ├── demo-runbook.md
│   ├── linkedin-post.md
│   └── linkedin-publish-checklist.md
└── snowflake/
    ├── 00_setup.sql
    ├── 01_apply_customer_scd2.sql
    ├── 02_build_dimensions_and_fact.sql
    └── 03_quality_checks.sql
```

The files under `data/bronze`, `data/silver`, and `data/gold` are CSV snapshots queried from the Databricks tables. They make the layer outputs reviewable in GitHub and can be used for a small Power BI demo.

`databricks/01_medallion_pipeline.py` is the single notebook source in the workspace and repository. It contains the complete Bronze, Silver, and Gold flow.

## 7. Sample datasets

### Customer columns

| Column | Meaning |
|---|---|
| `event_id` | Unique identifier for one customer change event |
| `batch_id` | Sample batch label: B001, B002, or B003 |
| `customer_id` | Natural customer key |
| `customer_name` | Customer name |
| `city` | Customer city at the event time |
| `segment` | Customer segment at the event time |
| `effective_ts` | Timestamp when this customer version becomes effective |

The customer file contains four starting records in B001, two changes in B002, and one change in B003.

### Order columns

| Column | Meaning |
|---|---|
| `order_line_id` | Unique order-line identifier |
| `order_id` | Order identifier; an order can have multiple lines |
| `order_ts` | Timestamp of the order |
| `customer_id` | Customer who placed the order |
| `product_id`, `product_name`, `category` | Product details |
| `quantity` | Units purchased |
| `unit_price` | Price per unit |

### Seeded defects

No invalid records are intentionally seeded in this sample. The Bronze-to-Silver rules and quarantine tables are present, but the sample produces zero quarantined rows. Adding a separate bad-record sample is a roadmap item so the failure path can be demonstrated without changing the clean source files.

## 8. Configuration and secrets

### Databricks notebook settings

The first notebook cell sets:

```python
catalog = "workspace"
schema = "scd2_demo"
volume = "project_files"
```

The notebook checks `/Volumes/workspace/scd2_demo/project_files/` for `customer_changes.csv` and `order_lines.csv`. If a file is present, it reads that file. If not, it uses the matching sample rows embedded in the notebook. Change these three values if your catalog, schema, or volume names differ.

### Secrets

The project does not require an API token, password, or committed connection string. Do not add Databricks credentials, Snowflake credentials, or personal access tokens to the notebook or repository. Use workspace-managed authentication when connecting from Databricks or Power BI.

## 9. Prerequisites and setup

1. A Databricks Free Edition workspace with a Unity Catalog volume and SQL warehouse.
2. A GitHub account for cloning or reviewing the project.
3. Optional: Power BI Desktop for the next reporting phase.
4. Optional: a Snowflake trial account if you want to explore the separate SQL extension.

In the connected Databricks workspace, the project schema is `workspace.scd2_demo` and the volume is `project_files`. The notebook creates the schema and volume if needed. You can upload the two source files to the volume manually; the notebook also has a small fallback sample so the first run does not depend on file upload.

The project currently uses Databricks Jobs for orchestration. No Azure Data Factory resource is part of this version.

## 10. How to run Phase 1

1. Open the [Databricks Job](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205?o=7474654531567302) and choose **Run now**.
2. To inspect or edit code, open the [single project notebook](https://dbc-31ba333a-8dff.cloud.databricks.com/editor/workspace/Shared/Retail_SCD2_Pipeline/01_Medallion_Pipeline?o=7474654531567302).
3. Review the catalog, schema, and volume settings at the top of the notebook.
4. Optionally upload the two files from `data/` to `/Volumes/workspace/scd2_demo/project_files/`.
5. Review the Bronze, Silver, quarantine, and Gold counts printed at the end of the successful run.

The Job uses Databricks-managed serverless compute and has no recurring schedule. Its on-failure notification is configured in the Job settings. The layer CSV snapshots in this repository are the sample outputs from the successful pipeline run.

## 11. Sample results

The completed sample run produced:

| Layer/check | Result |
|---|---:|
| Bronze customer events | 7 |
| Bronze order lines | 6 |
| Silver customer events | 7 |
| Silver order lines | 6 |
| Quarantined customer rows | 0 |
| Quarantined order rows | 0 |
| Gold customer versions | 7 |
| Current customers | 4 |
| Gold products / order dates | 4 / 4 |
| Gold fact rows | 6 |
| Gross sales | $214.50 |

For customer 1001, the January version is Austin/Standard from `2025-01-02 09:00:00` until `2025-02-10 14:30:00`. The Boston/Premium version starts at that boundary and is current. The January and February order lines resolve to different `CUSTOMER_SK` values.

The committed Bronze, Silver, and Gold CSV files are the table rows from this run. `gold_fact_order_line.csv` includes the historical customer key and `gross_sales` for each order line.

## 12. How to debug

| Symptom | What to check |
|---|---|
| Notebook cannot find an input file | Confirm the filename and volume path. If no file is uploaded, the notebook uses its built-in sample rows. |
| A row is missing from Silver | Check the required fields and timestamp/number formats. Review the matching quarantine table. |
| A fact has a null dimension key | Check for a customer version effective before the order, and confirm that product IDs match Silver orders. |
| Table is missing | Run the notebook from the first cell; Silver depends on Bronze and Gold depends on Silver. |
| Delta reports a schema mismatch on overwrite | The notebook uses `overwriteSchema` for its output tables so a full refresh replaces an older table schema when source types change. |
| Gross sales do not equal the sample | Confirm quantity and unit price types, then compare each `quantity * unit_price` in the Gold fact snapshot. |

## 13. Coding standards

- Use clear names that show the layer and grain, such as `silver_order_lines` and `gold_fact_order_line`.
- Keep notebook cells short: source, Bronze, Silver, Gold dimensions, Gold fact, and counts.
- Parse dates and numbers before using them in joins or measures.
- Use a deterministic surrogate key for customer versions so the same sample event produces the same key.
- Keep the customer natural key and source event ID so a row can be traced back to the input.
- Keep secrets out of source code and GitHub.
- Keep the sample output small enough to inspect as CSV.

## 14. Delivery roadmap

| Phase | Work | Status |
|---|---|---|
| 1 | Sample files, Databricks Bronze/Silver/Gold, SCD2, fact table, CSV snapshots, README/runbook | Complete |
| 2 | Add invalid sample records and explicit quality-check output | Planned |
| 3 | Build a Power BI report page over the Gold fact and dimensions | Planned |
| 4 | Create a Databricks Job and configure failure notification | Complete; manual run, no schedule |
| 5 | Optional manual Snowflake load, then consider incremental/automated loading | Optional |

## 15. How to explain this in an interview

> I built a small retail pipeline in Databricks using Bronze, Silver, and Gold layers. Bronze preserves source rows, Silver parses and validates them, and Gold contains a Type 2 customer dimension, product and date dimensions, and an order-line fact. I tested the historical join by making each order point to the customer version that was valid at order time. The sample has seven customer versions and six fact rows totaling $214.50. A Databricks Job runs the single notebook and is configured to email on failure. The Power BI report is the next deliverable.

Be clear about these tradeoffs:

- The sample is a full refresh and is not a production incremental load.
- The sample contains no invalid rows, so quarantine behavior is implemented but not demonstrated with rejected input.
- The Job is manually triggered; no recurring schedule is configured.
- Failure email configuration is in place, but delivery has not been tested by intentionally failing a run.
- The Power BI report is not built yet; the optional Snowflake SQL extension is not part of this run.

## License

No license has been added yet. The sample customer and order data is fictional.

