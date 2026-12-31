# Retail SCD Type 2 Medallion Pipeline

A small retail data engineering project that takes customer changes and order lines through Databricks Bronze, Silver, and Gold. The Gold layer keeps customer history with SCD Type 2 and models orders as a fact table for Power BI.

## Current result

The sample pipeline has been run on the Databricks Serverless Starter SQL warehouse. It created the Delta tables and the CSV snapshots in this repository.

| Check | Result |
| --- | ---: |
| Bronze customer events | 7 |
| Bronze order lines | 6 |
| Silver customer events / order lines | 7 / 6 |
| Quarantined customer / order rows | 0 / 0 |
| Gold customer versions / current customers | 7 / 4 |
| Gold products / order dates | 4 / 4 |
| Gold fact rows / gross sales | 6 / $214.50 |

The Jobs API did not start the notebook in this Free Edition workspace, so the successful run used Databricks SQL statements on the SQL warehouse. The simple Python notebook is included for an interactive **Run All** in the workspace.

## Medallion architecture

```mermaid
flowchart LR
    A[Customer changes and order CSVs] --> V[Unity Catalog volume]
    V --> B[Databricks Bronze Delta<br/>Raw rows + ingest time]
    B --> S[Databricks Silver Delta<br/>Cleaned + typed + deduplicated]
    S --> Q[Quarantine tables]
    S --> G1[Gold DIM_CUSTOMER<br/>SCD Type 2]
    S --> G2[Gold DIM_PRODUCT]
    S --> G3[Gold DIM_DATE]
    G1 --> F[Gold FACT_ORDER_LINE<br/>Point-in-time customer join]
    G2 --> F
    G3 --> F
    F --> P[Power BI]
    G1 -. manual optional load .-> SN[Snowflake]
    ADF[ADF orchestration overview] -. future design .-> B
    ADF -. failure alert branch .-> AL[Email or webhook]
```

Databricks owns the live Bronze, Silver, and Gold tables in this demo. Snowflake SQL files remain as an optional manual extension; Snowflake is not part of the current pipeline. ADF and failure alerts are documented design options, not deployed services. Power BI is a planned next step.

## Repository map

| Path | Purpose |
| --- | --- |
| `data/customer_changes.csv`, `data/order_lines.csv` | Source sample files |
| `data/bronze/` | CSV snapshots read back from the Databricks Bronze tables |
| `data/silver/` | CSV snapshots read back from the Databricks Silver tables |
| `data/gold/` | CSV snapshots for the Gold dimensions and fact table |
| `databricks/01_medallion_pipeline.py` | Simple Databricks notebook; reads volume CSVs or uses the included sample rows |
| `databricks/02_build_medallion.sql` | SQL version used to create the Databricks Delta layers |
| `snowflake/` | Optional Snowflake SQL extension, not used in the current run |
| `docs/architecture-and-orchestration.md` | Layer definitions, SCD2 logic, and ADF overview |
| `docs/demo-runbook.md` | Run and presentation steps |
| `docs/linkedin-post.md` | Current LinkedIn post and carousel outline |
| `docs/linkedin-publish-checklist.md` | Screenshot and publishing checklist |

## Tables created

- **Bronze:** `bronze_customer_changes`, `bronze_order_lines`
- **Silver:** `silver_customer_changes`, `silver_order_lines`, `quarantine_customer_changes`, `quarantine_order_lines`
- **Gold:** `gold_dim_customer`, `gold_dim_product`, `gold_dim_date`, `gold_fact_order_line`

The table names are under `workspace.scd2_demo`. The committed CSVs are small, readable snapshots from the actual Databricks tables; they are useful for review and for building a simple Power BI demo.

## Run it

1. Open the [Databricks notebook](https://dbc-31ba333a-8dff.cloud.databricks.com/editor/notebooks/3503194563558075?o=7474654531567302) in the connected workspace. It uses uploaded files from `/Volumes/workspace/scd2_demo/project_files/` when they exist, or its included sample rows otherwise.
2. For the SQL warehouse route, run the statements in `databricks/02_build_medallion.sql` in order. Each statement is a small table build.
3. Check counts with the queries in `docs/demo-runbook.md`.
4. Connect Power BI Desktop to the Databricks SQL warehouse and use `gold_fact_order_line` with the Gold dimensions.

The data and report are intentionally small. The notebook overwrites the demo tables on each run; this is a full refresh, not a production incremental ingestion pattern.

## SCD Type 2

Each customer version has `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`. A later customer event closes the earlier version at its effective timestamp. Each order fact joins to the customer version where `VALID_FROM <= ORDER_TS < VALID_TO` (or `VALID_TO` is null for the current version).

## Limits and next steps

- The sample run is complete; Power BI report pages are not built yet.
- ADF orchestration and failure notifications are overview/design only.
- Snowflake scripts are kept for an optional manual downstream load, outside the current Medallion flow.
- Next: build a one-page Power BI report, capture screenshots, and show the ADF failure branch as a clearly labeled design overview.

