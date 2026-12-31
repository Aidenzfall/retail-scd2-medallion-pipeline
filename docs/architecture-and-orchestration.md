# Architecture and orchestration

## Medallion layers

| Layer | Platform | Purpose | Tables/files |
| --- | --- | --- | --- |
| Source | CSV | Customer events and retail order lines | `data/customer_changes.csv`, `data/order_lines.csv` |
| Bronze | Databricks Delta | Keep source fields and add `ingested_at` | `bronze_customer_changes`, `bronze_order_lines` |
| Silver | Databricks Delta | Normalize text, parse timestamps/numbers, remove duplicate keys, separate bad rows | `silver_customer_changes`, `silver_order_lines`, quarantine tables |
| Gold | Databricks Delta | Star schema with customer history and point-in-time sales | `gold_dim_customer`, `gold_dim_product`, `gold_dim_date`, `gold_fact_order_line` |
| Orchestration | Databricks Jobs | Start the single notebook on serverless compute | `Retail_SCD2_Medallion_Pipeline` |
| BI | Power BI | Sales and customer history reporting | Planned; use Gold tables |

All three Medallion layers are in Databricks for this project. The repository also has Snowflake SQL as an optional extension for a later manual load. Snowflake is not used by the current pipeline run.

## Data flow

```mermaid
flowchart LR
    A[CSV files or sample fallback] --> V[Unity Catalog volume]
    J[Databricks Job<br/>manual Run now] --> N[Single Python notebook]
    V --> N
    N --> B[Databricks Bronze]
    B --> C[Databricks Silver]
    C --> Q[Quarantine]
    C --> D[Gold customer SCD2]
    C --> E[Gold product dimension]
    C --> F[Gold date dimension]
    D --> G[Gold order-line fact]
    E --> G
    F --> G
    G --> P[Power BI report]
    J -. on failure .-> Alert[Databricks email notification]
```

The single Python notebook uses the uploaded files under `/Volumes/workspace/scd2_demo/project_files/` when present. For a first run, it uses the same small rows included in this repository. The Databricks Job runs the notebook using serverless compute and is manually triggered; there is no recurring schedule.

## SCD Type 2 and fact grain

`CUSTOMER_ID` is the natural key. Every customer event creates a version in `GOLD_DIM_CUSTOMER` with a deterministic `CUSTOMER_SK`, `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`. The next event timestamp for a customer becomes the prior row's `VALID_TO`; the last version remains current.

The fact grain is one order line. Its customer join uses `ORDER_TS >= VALID_FROM` and `ORDER_TS < VALID_TO`, with a null `VALID_TO` treated as open ended. That keeps historical customer values on old orders after a later address or segment change.

The sample has three event batches. B001 creates four customers, B002 changes customers 1001 and 1003, and B003 changes customer 1002. The sample contains seven events, six order lines, seven customer versions, four current customers, and $214.50 in gross sales.

## Run state and alerting

The saved Databricks Job is `Retail_SCD2_Medallion_Pipeline`. It runs the single workspace notebook at `/Shared/Retail_SCD2_Pipeline/01_Medallion_Pipeline` on Databricks-managed serverless compute. The Job has a manual **Run now** trigger and no recurring schedule.

An on-failure email notification is configured in the Job settings. The pipeline has completed a successful run; the notification configuration is present, but delivery has not been tested by intentionally causing a failure. A future improvement could add richer alert context such as the failed task, batch ID, row counts, and run link.

The Job page is available at [Retail_SCD2_Medallion_Pipeline](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205?o=7474654531567302), and the [latest successful run](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205/runs/1123398999681168?o=7474654531567302) is recorded there. Azure Data Factory is not part of the current implementation.

## Power BI report ideas

- Gross sales and order count by month, category, and segment.
- Average order value and distinct customers.
- Drill-through customer history with `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`.
- A quality page with Silver row counts, quarantine counts, and unmatched fact keys.

