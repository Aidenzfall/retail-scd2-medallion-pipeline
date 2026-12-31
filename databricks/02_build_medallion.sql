-- Small SQL version of the sample pipeline.
-- Run the statements in order in the Databricks SQL editor.
-- The source VALUES match data/customer_changes.csv and data/order_lines.csv.

CREATE SCHEMA IF NOT EXISTS workspace.scd2_demo;

-- BRONZE: preserve source values and add the load time.
CREATE OR REPLACE TABLE workspace.scd2_demo.bronze_customer_changes USING DELTA AS
SELECT event_id, batch_id, customer_id, customer_name, city, segment, effective_ts,
       current_timestamp() AS ingested_at
FROM VALUES
('evt-1001-01','B001','1001','Avery Patel','Austin','Standard','2025-01-02 09:00:00'),
('evt-1002-01','B001','1002','Jordan Kim','Denver','Standard','2025-01-02 09:00:00'),
('evt-1003-01','B001','1003','Morgan Lee','Seattle','Premium','2025-01-02 09:00:00'),
('evt-1004-01','B001','1004','Riley Chen','Chicago','Standard','2025-01-02 09:00:00'),
('evt-1001-02','B002','1001','Avery Patel','Boston','Premium','2025-02-10 14:30:00'),
('evt-1003-02','B002','1003','Morgan Lee','Seattle','VIP','2025-02-12 11:15:00'),
('evt-1002-02','B003','1002','Jordan Kim','Portland','Premium','2025-03-05 08:45:00')
AS s(event_id,batch_id,customer_id,customer_name,city,segment,effective_ts);

CREATE OR REPLACE TABLE workspace.scd2_demo.bronze_order_lines USING DELTA AS
SELECT order_line_id, order_id, order_ts, customer_id, product_id, product_name, category,
       quantity, unit_price, current_timestamp() AS ingested_at
FROM VALUES
('ol-50001','ord-5001','2025-01-15 10:12:00','1001','p-01','Everyday Mug','Home','2','12.50'),
('ol-50002','ord-5001','2025-01-15 10:12:00','1002','p-02','Canvas Tote','Accessories','1','24.00'),
('ol-50003','ord-5002','2025-02-18 16:05:00','1001','p-03','Desk Lamp','Home','1','45.00'),
('ol-50004','ord-5003','2025-02-20 12:20:00','1003','p-01','Everyday Mug','Home','3','12.50'),
('ol-50005','ord-5004','2025-03-10 18:42:00','1002','p-04','Travel Bottle','Accessories','2','19.00'),
('ol-50006','ord-5004','2025-03-10 18:42:00','1004','p-03','Desk Lamp','Home','1','45.00')
AS s(order_line_id,order_id,order_ts,customer_id,product_id,product_name,category,quantity,unit_price);

-- SILVER: trim values, parse types, and keep invalid records in quarantine.
CREATE OR REPLACE TABLE workspace.scd2_demo.silver_customer_changes USING DELTA AS
SELECT event_id, batch_id, trim(customer_id) AS customer_id, trim(customer_name) AS customer_name,
       trim(city) AS city, trim(segment) AS segment,
       to_timestamp(effective_ts,'yyyy-MM-dd HH:mm:ss') AS effective_ts, ingested_at
FROM workspace.scd2_demo.bronze_customer_changes
WHERE event_id IS NOT NULL AND trim(event_id) <> '' AND customer_id IS NOT NULL
  AND customer_name IS NOT NULL AND to_timestamp(effective_ts,'yyyy-MM-dd HH:mm:ss') IS NOT NULL;

CREATE OR REPLACE TABLE workspace.scd2_demo.silver_order_lines USING DELTA AS
SELECT order_line_id, order_id, to_timestamp(order_ts,'yyyy-MM-dd HH:mm:ss') AS order_ts,
       customer_id, product_id, product_name, category, cast(quantity AS INT) AS quantity,
       cast(unit_price AS DECIMAL(12,2)) AS unit_price, ingested_at
FROM workspace.scd2_demo.bronze_order_lines
WHERE order_line_id IS NOT NULL AND to_timestamp(order_ts,'yyyy-MM-dd HH:mm:ss') IS NOT NULL
  AND customer_id IS NOT NULL AND product_id IS NOT NULL AND cast(quantity AS INT) > 0
  AND cast(unit_price AS DECIMAL(12,2)) >= 0;

CREATE OR REPLACE TABLE workspace.scd2_demo.quarantine_customer_changes USING DELTA AS
SELECT *, 'missing required field or invalid effective timestamp' AS quarantine_reason
FROM workspace.scd2_demo.bronze_customer_changes
WHERE event_id IS NULL OR trim(event_id) = '' OR customer_id IS NULL OR customer_name IS NULL
  OR to_timestamp(effective_ts,'yyyy-MM-dd HH:mm:ss') IS NULL;

CREATE OR REPLACE TABLE workspace.scd2_demo.quarantine_order_lines USING DELTA AS
SELECT *, 'missing required field or invalid order values' AS quarantine_reason
FROM workspace.scd2_demo.bronze_order_lines
WHERE order_line_id IS NULL OR to_timestamp(order_ts,'yyyy-MM-dd HH:mm:ss') IS NULL
  OR customer_id IS NULL OR product_id IS NULL OR cast(quantity AS INT) <= 0
  OR cast(unit_price AS DECIMAL(12,2)) < 0;

-- GOLD: SCD Type 2 customer dimension and product/date dimensions.
CREATE OR REPLACE TABLE workspace.scd2_demo.gold_dim_customer USING DELTA AS
WITH versions AS (
  SELECT event_id, customer_id, customer_name, city, segment, effective_ts,
         lead(effective_ts) OVER (PARTITION BY customer_id ORDER BY effective_ts) AS valid_to
  FROM workspace.scd2_demo.silver_customer_changes
)
SELECT sha2(concat_ws('|', customer_id, cast(effective_ts AS STRING)), 256) AS customer_sk,
       customer_id, customer_name, city, segment, effective_ts AS valid_from, valid_to,
       valid_to IS NULL AS is_current, event_id AS source_event_id
FROM versions;

CREATE OR REPLACE TABLE workspace.scd2_demo.gold_dim_product USING DELTA AS
SELECT sha2(product_id, 256) AS product_sk, product_id, product_name, category
FROM workspace.scd2_demo.silver_order_lines
GROUP BY product_id, product_name, category;

CREATE OR REPLACE TABLE workspace.scd2_demo.gold_dim_date USING DELTA AS
SELECT cast(date_format(full_date,'yyyyMMdd') AS INT) AS date_key, full_date,
       year(full_date) AS year, month(full_date) AS month, day(full_date) AS day
FROM (SELECT DISTINCT to_date(order_ts) AS full_date FROM workspace.scd2_demo.silver_order_lines);

-- Gold fact: resolve the customer version that was active at order time.
CREATE OR REPLACE TABLE workspace.scd2_demo.gold_fact_order_line USING DELTA AS
SELECT o.order_line_id, o.order_id, o.order_ts, d.date_key, c.customer_sk, o.customer_id,
       p.product_sk, o.product_id, o.quantity, o.unit_price,
       cast(o.quantity * o.unit_price AS DECIMAL(12,2)) AS gross_sales
FROM workspace.scd2_demo.silver_order_lines o
LEFT JOIN workspace.scd2_demo.gold_dim_customer c
  ON o.customer_id = c.customer_id AND o.order_ts >= c.valid_from
 AND (o.order_ts < c.valid_to OR c.valid_to IS NULL)
LEFT JOIN workspace.scd2_demo.gold_dim_product p ON o.product_id = p.product_id
LEFT JOIN workspace.scd2_demo.gold_dim_date d ON to_date(o.order_ts) = d.full_date;

