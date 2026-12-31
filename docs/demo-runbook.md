# Demo runbook

## 1. Open the Databricks project

1. Open the notebook linked in the repository README.
2. The notebook uses these files if they are uploaded to the Unity Catalog volume:
   - `/Volumes/workspace/scd2_demo/project_files/customer_changes.csv`
   - `/Volumes/workspace/scd2_demo/project_files/order_lines.csv`
3. If the files are not uploaded, the notebook uses the same small sample rows stored in `data/`.

## 2. Run the Medallion layers

Open the [Databricks Job](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205?o=7474654531567302) and select **Run now**. The Job invokes the single workspace notebook at `/Shared/Retail_SCD2_Pipeline/01_Medallion_Pipeline` using serverless compute. It creates the Bronze, Silver, quarantine, and Gold Delta tables under `workspace.scd2_demo`. The [latest successful run](https://dbc-31ba333a-8dff.cloud.databricks.com/jobs/331105602107205/runs/1123398999681168?o=7474654531567302) is available for review.

To edit or run the notebook directly, open the [shared pipeline notebook](https://dbc-31ba333a-8dff.cloud.databricks.com/editor/workspace/Shared/Retail_SCD2_Pipeline/01_Medallion_Pipeline?o=7474654531567302). The layer CSVs in the repository are snapshots of the sample data processed by the pipeline.

Expected checks from the sample:

- Bronze: 7 customer events and 6 order lines.
- Silver: 7 valid customer events and 6 valid order lines.
- Quarantine: 0 customer rows and 0 order rows.
- Gold: 7 customer versions, 4 current customers, 4 products, 4 order dates, and 6 fact rows.
- Gross sales: `$214.50`.

The repository directories `data/bronze/`, `data/silver/`, and `data/gold/` contain CSV snapshots queried from the Databricks tables.

## 3. Verify SCD Type 2 and the fact table

Run these in the Databricks SQL editor:

```sql
SELECT customer_id, city, segment, valid_from, valid_to, is_current
FROM workspace.scd2_demo.gold_dim_customer
ORDER BY customer_id, valid_from;

SELECT order_id, order_ts, customer_id, customer_sk, product_id, gross_sales
FROM workspace.scd2_demo.gold_fact_order_line
ORDER BY order_ts, order_line_id;

SELECT count(*) AS fact_rows, sum(gross_sales) AS gross_sales
FROM workspace.scd2_demo.gold_fact_order_line;
```

Compare customer 1001's January and February sales. Its customer surrogate key should differ because the February sale uses the Boston/Premium version.

## 4. Build the Power BI page

Connect Power BI Desktop to the Databricks SQL warehouse and load `gold_fact_order_line` and the Gold dimensions. A useful first page has:

- Gross Sales, Order Count, and Average Order Value cards.
- Monthly sales columns and category breakdown.
- A customer history table with city, segment, and effective dates.

The Power BI report is not included in the current completed run; capture it after building the page.

## 5. Optional Snowflake extension

The SQL files in `snowflake/` are kept for a later manual-load demo. If you use them, load the Silver exports into Snowflake staging, apply the SCD2 batches, and build the fact/dimensions there. That route is separate from the current Databricks Gold flow.

## 6. Orchestration and alerts

The Databricks Job is configured for manual runs and sends an email notification on failure. No recurring schedule is set. The notebook and saved Job have completed successfully; notification delivery has not been tested by intentionally failing a run. Azure Data Factory is not used in this version.

