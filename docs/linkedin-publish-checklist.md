# LinkedIn publishing checklist

## Finish the demo before calling it end to end

1. Upload `data/customer_changes.csv` and `data/order_lines.csv` to the Databricks volume `workspace.scd2_demo.project_files`.
2. Run the Databricks notebook and capture the output counts. The sample is expected to have 7 customer events, 6 order lines, and 0 rejected rows; use the observed counts in the post.
3. Export the Silver CSV files and load them into Snowflake staging.
4. Run the three Snowflake customer batches in order, build the fact and dimensions, and save the quality-check results.
5. Build one Power BI page with sales by month/category and one customer-history view.
6. Configure a Databricks job failure email if the Free Edition workspace allows it. If not, show the designed alert branch and say it is an overview.

## Capture these screenshots

- Databricks notebook with the run output visible.
- Snowflake customer 1001 history with both versions and their effective dates.
- Snowflake fact table or quality-check result showing the loaded rows.
- Power BI overview with a few readable measures and charts.
- Optional: the Databricks failure notification setting or the ADF overview diagram.

Crop out unrelated workspace content. Hide account email addresses, tokens, server details, and any personal information. The sample data in this repo is fictional.

## Make the post easy to scan

- Lead with the business problem: customer attributes change, but reporting needs the historical value.
- Use a short project description, then 3–5 bullets on what the pipeline does.
- Include one concrete result from a run and the GitHub link.
- Label ADF as a design overview. Don’t imply the project uses a deployed ADF service.
- Post the repo link with the carousel. Keep the LinkedIn post draft in `docs/linkedin-post.md` factual and replace every placeholder before using the completed-project version.
