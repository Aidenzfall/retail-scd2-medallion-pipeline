# Checklist

## Project proof captured

- Bronze and Silver have 7 customer events and 6 order lines.
- Both quarantine tables are empty for the sample.
- Gold has 7 customer versions, 4 current customers, 4 products, 4 dates, and 6 fact rows.
- Gross sales total `$214.50`.
- The CSV snapshots from these Databricks tables are in `data/bronze/`, `data/silver/`, and `data/gold/`.

## Capture these screenshots

- Databricks SQL results showing the counts and total.
- Gold customer 1001 history showing the old and new versions.
- The README Medallion diagram, exported as a clean image or recreated as a carousel slide.
- Power BI page after it is built.

Crop out account email addresses, workspace IDs, tokens, and unrelated workspace content. The sample data is fictional.

## Keep the post accurate

- Say that Databricks owns Bronze, Silver, and Gold in this version.
- Say the run used the Databricks SQL warehouse; the Jobs API did not launch in this Free Edition workspace.
- Label ADF orchestration and failure alerts as design overview only.
- Describe Power BI as the next step until a report page exists.
- Include the repository link: https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

