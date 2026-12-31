# LinkedIn post options

## Post now: project in progress

I’m building a retail data engineering portfolio project to demonstrate customer history with SCD Type 2.

The project uses:

• Databricks for a simple Bronze/Silver notebook and Delta tables.
• Snowflake SQL for the customer history dimension and fact/dimension model.
• Power BI as the planned reporting layer.

The repo includes sample customer-change batches, order data, the notebook, Snowflake SQL, and a runbook. I’ve set up the Databricks project schema and volume. The next step is to run the sample end to end and capture the results.

The current demo uses a manual CSV handoff into Snowflake. Azure Data Factory orchestration is documented as an overview; I’m not claiming a deployed ADF pipeline.

Project repo: https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

#DataEngineering #Databricks #Snowflake #SQL #PowerBI #SCDType2 #MedallionArchitecture

## Post after the end-to-end demo is run

Use this version after you have run the Databricks notebook, loaded Snowflake, and built the Power BI report. Replace the bracketed items with results you actually observed.

I built a retail customer-history pipeline using Databricks, Snowflake SQL, and Power BI.

The pipeline takes customer-change and order files through Databricks Bronze and Silver, validates the records, then loads Snowflake dimensions and an order-line fact table. The `DIM_CUSTOMER` table keeps each version with `VALID_FROM`, `VALID_TO`, and `IS_CURRENT`. Facts join to the customer version valid at the time of the order.

What I verified:

• [number] valid customer change rows and [number] valid order lines.
• [number] customer history versions, with [number] current versions.
• [one concrete result from the Power BI report].

I also documented the ADF orchestration design and [configured a Databricks failure email / documented the alert flow]. The demo uses a manual CSV transfer because I’m using free-account setups.

Code and runbook: https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

#DataEngineering #Databricks #Snowflake #SQL #PowerBI #SCDType2 #MedallionArchitecture

## Carousel outline

1. **Cover:** Retail customer history pipeline — Databricks + Snowflake + Power BI.
2. **Architecture:** Use the Mermaid diagram in the repo README. Label ADF as an overview design.
3. **SCD Type 2:** Show one customer's old and new versions with the effective-date boundary.
4. **Results:** Show the actual Databricks counts and Snowflake quality-check output.
5. **Report:** Show the Power BI page after it has been built.

For the first post, use only the cover, architecture, and current Databricks setup. Add Snowflake and Power BI screenshots after they exist.
