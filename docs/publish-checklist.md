# Publishing Checklist

## Project proof captured

- Bronze and Silver have 7 customer events and 6 order lines.
- Both quarantine tables are empty for the sample.
- Gold has 7 customer versions, 4 current customers, 4 products, 4 dates, and 6 fact rows.
- Gross sales total `$214.50`.
- The CSV snapshots from these Databricks tables are in `data/bronze/`, `data/silver/`, and `data/gold/`.
- The single-notebook Databricks Job has a successful run in its run history.
- The Job is configured for on-failure email notification and manual runs.

## Capture these screenshots

- Databricks SQL results showing the counts and total.
- Databricks Job page showing its successful run and failure notification setting.
- Gold customer 1001 history showing the old and new versions.
- The README Medallion diagram, exported as a clean image or recreated as a carousel slide.
- Power BI page after it is built.

Crop out account email addresses, workspace IDs, tokens, and unrelated workspace content. The sample data is fictional.

## Keep the post accurate

- Say that Databricks owns Bronze, Silver, and Gold in this version.
- Describe the Databricks Job as manually triggered and configured for failure email notifications.
- Describe Power BI as the next step until a report page exists.
- Include the repository link: https://github.com/Aidenzfall/retail-scd2-medallion-pipeline

