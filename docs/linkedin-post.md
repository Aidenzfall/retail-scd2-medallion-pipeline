# LinkedIn post draft

## Main post

Customer data changes over time. But when a customer moves or changes segment, historical sales reports should still show the details that were true when the order happened.

That is the problem I explored in my retail data engineering project using Databricks Medallion Architecture and SCD Type 2.

The sample pipeline takes customer-change and order-line CSVs through three layers:

🔹 **Bronze** keeps the incoming rows and adds an ingestion timestamp.  
🔹 **Silver** trims and types the data, removes duplicate keys, and sends invalid records to quarantine.  
🔹 **Gold** builds an SCD Type 2 customer dimension, product and date dimensions, and an order-line fact table.

For example, customer 1001 starts in Austin in the Standard segment, then changes to Boston and Premium. The January order points to the Austin/Standard history row. A later order points to the Boston/Premium version. That is the key SCD Type 2 behavior: preserve the old version and attach each sale to the version valid at that time.

I ran and checked the sample tables in Databricks. The results were **7 customer history versions, 4 current customers, 6 fact rows, and $214.50 in gross sales**. I also added the Bronze, Silver, and Gold CSV snapshots to the repository so the outputs are easy to inspect.

The project has one simplified Databricks notebook. Power BI is my next step. ADF orchestration and failure alerts are documented as design ideas and are not deployed in this demo.

📂 **Project repository:** https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

#DataEngineering #Databricks #MedallionArchitecture #SCDType2 #PySpark #DeltaLake #PowerBI

## Carousel outline

1. **Cover:** Retail customer history pipeline — Databricks Medallion Architecture.
2. **Business problem:** Show customer 1001 changing from Austin/Standard to Boston/Premium.
3. **Architecture:** Bronze → Silver → Gold → Power BI; label ADF as a future overview design.
4. **Results:** Show the 7 customer versions, 4 current customers, 6 facts, and `$214.50` gross sales.
5. **What’s next:** Power BI report page, then supported orchestration and alerting options.

## Screenshot checklist

- A clean architecture visual based on the README diagram.
- Gold customer 1001 history with its two effective-date ranges.
- Databricks SQL results or a table view with the sample metrics.
- Add a Power BI screenshot after the report page has been built.

Crop out account email addresses, workspace IDs, tokens, and unrelated workspace content before posting.

