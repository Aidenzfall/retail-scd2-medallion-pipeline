# LinkedIn post draft

I built a small retail data engineering project to practice the Databricks Medallion Architecture and SCD Type 2.

Customer changes and order lines flow through:

• **Bronze:** source rows with ingestion timestamps.
• **Silver:** typed, cleaned, deduplicated rows, with invalid data separated into quarantine tables.
• **Gold:** a customer history dimension, product and date dimensions, and an order-line fact table.

I ran the sample in Databricks and verified 7 customer history versions, 4 current customers, 6 fact rows, and `$214.50` in gross sales. The fact table links each order to the customer version that was valid at the time of purchase.

The repository includes the notebook, a SQL build script, source files, and Bronze/Silver/Gold CSV snapshots from the Databricks tables:
https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

Next, I’m building a Power BI page on top of the Gold tables. ADF orchestration and pipeline failure alerts are documented as a design overview; they are not deployed in this free-account demo.

#DataEngineering #Databricks #MedallionArchitecture #SCDType2 #SQL #PowerBI

## Carousel outline

1. **Cover:** Retail customer history pipeline — Databricks Medallion Architecture.
2. **Architecture:** Use the README Mermaid flow; label ADF as an overview design.
3. **SCD Type 2:** Show the two customer 1001 versions and their effective dates from `data/gold/gold_dim_customer.csv`.
4. **Results:** Show the Bronze, Silver, and Gold row counts and the `$214.50` total.
5. **Next step:** Power BI report page after it is built.

## Screenshot checklist

- Databricks Gold table list or SQL results with the actual counts.
- Customer 1001 history with both versions and their date boundaries.
- A simple architecture graphic based on the README.
- Power BI report after the page is complete.

Crop out personal account details and workspace identifiers before publishing screenshots.

