# Architecture and orchestration

## Medallion layers

| Layer | Platform | Purpose | Tables/files |
| --- | --- | --- | --- |
| Source | CSV | Customer events and retail order lines | `data/customer_changes.csv`, `data/order_lines.csv` |
| Bronze | Databricks Delta | Keep source fields and add `ingested_at` | `bronze_customer_changes`, `bronze_order_lines` |
| Silver | Databricks Delta | Normalize text, parse timestamps/numbers, remove duplicate keys, separate bad rows | `silver_customer_changes`, `silver_order_lines`, quarantine tables |
| Gold | Databricks Delta | Star schema with customer history and point-in-time sales | `gold_dim_customer`, `gold_dim_product`, `gold_dim_date`, `gold_fact_order_line` |
| BI | Power BI | Sales and customer history reporting | Planned; use Gold tables |

All three Medallion layers are in Databricks for this project. The repository also has Snowflake SQL as an optional extension for a later manual load. Snowflake is not used by the current pipeline run.

## Data flow

```mermaid
flowchart LR
    A[CSV files or sample fallback] --> B[Databricks Bronze]
    B --> C[Databricks Silver]
    C --> Q[Quarantine]
    C --> D[Gold customer SCD2]
    C --> E[Gold product dimension]
    C --> F[Gold date dimension]
    D --> G[Gold order-line fact]
    E --> G
    F --> G
    G --> P[Power BI]
    ADF[ADF overview] -. possible orchestration .-> B
    B -. failed run .-> Alert[Email or webhook alert]
```

The Python notebook uses the uploaded files under `/Volumes/workspace/scd2_demo/project_files/` when present. For a first run, it uses the same small rows included in this repository. The SQL version in `databricks/02_build_medallion.sql` creates the same sample Delta tables with simple statements.

## SCD Type 2 and fact grain

`CUSTOMER_ID` is the natural key. Every customer event creates a version in `GOLD_DIM_CUSTOMER` with a deterministic `CUSTOMER_SK`, `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`. The next event timestamp for a customer becomes the prior row's `VALID_TO`; the last version remains current.

The fact grain is one order line. Its customer join uses `ORDER_TS >= VALID_FROM` and `ORDER_TS < VALID_TO`, with a null `VALID_TO` treated as open ended. That keeps historical customer values on old orders after a later address or segment change.

The sample has three event batches. B001 creates four customers, B002 changes customers 1001 and 1003, and B003 changes customer 1002. The sample contains seven events, six order lines, seven customer versions, four current customers, and $214.50 in gross sales.

## Run state and alerting

The Databricks SQL warehouse successfully created all Bronze, Silver, quarantine, and Gold tables. The connected Free Edition workspace rejected a notebook Jobs API submission because it does not support that task's `Client-1` channel. The Python notebook is available for an interactive run in the workspace; the SQL file is the verified warehouse route.

No recurring job or failure notification is configured. If a supported job is created later, configure its on-failure notification to include the job name, run ID, failed task, batch ID, row counts, and run link. If notifications are unavailable in Free Edition, show the failed run and explain this alert branch in the walkthrough.

## ADF orchestration overview (design only)

```mermaid
flowchart TD
    T[Schedule or file arrival] --> V[Validate batch and parameters]
    V --> D[Run Databricks Medallion notebook]
    D --> Q{Quality gates pass?}
    Q -- Yes --> P[Refresh Power BI model]
    Q -- No --> A[Write failure details]
    D -- Failure --> A
    A --> E[Email or webhook alert]
```

This is a proposed ADF flow, not a deployed Azure Data Factory pipeline. The currently verified execution was manual SQL in Databricks. ADF and automatic alert delivery should be described as future design work in a public post.

## Power BI report ideas

- Gross sales and order count by month, category, and segment.
- Average order value and distinct customers.
- Drill-through customer history with `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`.
- A quality page with Silver row counts, quarantine counts, and unmatched fact keys.

