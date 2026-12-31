# Databricks notebook source
# MAGIC %md
# MAGIC # Retail SCD Type 2 pipeline
# MAGIC
# MAGIC One simple notebook for Bronze, Silver, and Gold.

# COMMAND ----------

# Change these names if your workspace uses different names.
catalog = "workspace"
schema = "scd2_demo"
volume = "project_files"
base = f"/Volumes/{catalog}/{schema}/{volume}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.{volume}")

# COMMAND ----------

# Use uploaded CSV files when present; otherwise use the sample rows below.
customer_columns = ["event_id", "batch_id", "customer_id", "customer_name", "city", "segment", "effective_ts"]
customer_rows = [
    ("evt-1001-01", "B001", "1001", "Avery Patel", "Austin", "Standard", "2025-01-02 09:00:00"),
    ("evt-1002-01", "B001", "1002", "Jordan Kim", "Denver", "Standard", "2025-01-02 09:00:00"),
    ("evt-1003-01", "B001", "1003", "Morgan Lee", "Seattle", "Premium", "2025-01-02 09:00:00"),
    ("evt-1004-01", "B001", "1004", "Riley Chen", "Chicago", "Standard", "2025-01-02 09:00:00"),
    ("evt-1001-02", "B002", "1001", "Avery Patel", "Boston", "Premium", "2025-02-10 14:30:00"),
    ("evt-1003-02", "B002", "1003", "Morgan Lee", "Seattle", "VIP", "2025-02-12 11:15:00"),
    ("evt-1002-02", "B003", "1002", "Jordan Kim", "Portland", "Premium", "2025-03-05 08:45:00"),
]

order_columns = ["order_line_id", "order_id", "order_ts", "customer_id", "product_id", "product_name", "category", "quantity", "unit_price"]
order_rows = [
    ("ol-50001", "ord-5001", "2025-01-15 10:12:00", "1001", "p-01", "Everyday Mug", "Home", "2", "12.50"),
    ("ol-50002", "ord-5001", "2025-01-15 10:12:00", "1002", "p-02", "Canvas Tote", "Accessories", "1", "24.00"),
    ("ol-50003", "ord-5002", "2025-02-18 16:05:00", "1001", "p-03", "Desk Lamp", "Home", "1", "45.00"),
    ("ol-50004", "ord-5003", "2025-02-20 12:20:00", "1003", "p-01", "Everyday Mug", "Home", "3", "12.50"),
    ("ol-50005", "ord-5004", "2025-03-10 18:42:00", "1002", "p-04", "Travel Bottle", "Accessories", "2", "19.00"),
    ("ol-50006", "ord-5004", "2025-03-10 18:42:00", "1004", "p-03", "Desk Lamp", "Home", "1", "45.00"),
]

files = [file.name for file in dbutils.fs.ls(base)]
customers_source = spark.read.option("header", True).csv(f"{base}/customer_changes.csv") if "customer_changes.csv" in files else spark.createDataFrame(customer_rows, customer_columns)
orders_source = spark.read.option("header", True).csv(f"{base}/order_lines.csv") if "order_lines.csv" in files else spark.createDataFrame(order_rows, order_columns)

# COMMAND ----------

# BRONZE: keep the input values and add when they arrived.
from pyspark.sql.functions import col, trim, to_timestamp, current_timestamp

customers_source.withColumn("ingested_at", current_timestamp()).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.bronze_customer_changes")
orders_source.withColumn("ingested_at", current_timestamp()).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.bronze_order_lines")

# COMMAND ----------

# SILVER: clean and type the records. Invalid rows go to quarantine.
customers = spark.table(f"{catalog}.{schema}.bronze_customer_changes")
customers = customers.withColumn("customer_id", trim(col("customer_id")))
customers = customers.withColumn("customer_name", trim(col("customer_name")))
customers = customers.withColumn("city", trim(col("city")))
customers = customers.withColumn("segment", trim(col("segment")))
customers = customers.withColumn("effective_ts", to_timestamp(col("effective_ts"), "yyyy-MM-dd HH:mm:ss"))

bad_customers = customers.filter(col("event_id").isNull() | col("customer_id").isNull() | col("customer_name").isNull() | col("effective_ts").isNull())
good_customers = customers.filter(col("event_id").isNotNull() & col("customer_id").isNotNull() & col("customer_name").isNotNull() & col("effective_ts").isNotNull()).dropDuplicates(["event_id"])

orders = spark.table(f"{catalog}.{schema}.bronze_order_lines")
orders = orders.withColumn("order_ts", to_timestamp(col("order_ts"), "yyyy-MM-dd HH:mm:ss"))
orders = orders.withColumn("quantity", col("quantity").cast("int"))
orders = orders.withColumn("unit_price", col("unit_price").cast("decimal(12,2)"))

bad_orders = orders.filter(col("order_line_id").isNull() | col("order_ts").isNull() | col("quantity").isNull() | (col("quantity") <= 0) | col("unit_price").isNull() | (col("unit_price") < 0))
good_orders = orders.filter(col("order_line_id").isNotNull() & col("order_ts").isNotNull() & col("quantity").isNotNull() & (col("quantity") > 0) & col("unit_price").isNotNull() & (col("unit_price") >= 0)).dropDuplicates(["order_line_id"])

good_customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.silver_customer_changes")
good_orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.silver_order_lines")
bad_customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.quarantine_customer_changes")
bad_orders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.quarantine_order_lines")

# COMMAND ----------

# GOLD: create customer history, product/date dimensions, and the order-line fact.
from pyspark.sql.window import Window
from pyspark.sql.functions import lead, sha2, concat_ws, date_format, to_date, year, month, dayofmonth

customer_window = Window.partitionBy("customer_id").orderBy("effective_ts")
dim_customer = good_customers.withColumn("valid_to", lead("effective_ts").over(customer_window))
dim_customer = dim_customer.withColumn("customer_sk", sha2(concat_ws("|", col("customer_id"), col("effective_ts").cast("string")), 256))
dim_customer = dim_customer.withColumn("is_current", col("valid_to").isNull())
dim_customer = dim_customer.select("customer_sk", "customer_id", "customer_name", "city", "segment", col("effective_ts").alias("valid_from"), "valid_to", "is_current", col("event_id").alias("source_event_id"))

dim_product = good_orders.select("product_id", "product_name", "category").dropDuplicates(["product_id"])
dim_product = dim_product.withColumn("product_sk", sha2(col("product_id"), 256)).select("product_sk", "product_id", "product_name", "category")

dim_date = good_orders.select(to_date("order_ts").alias("full_date")).dropDuplicates()
dim_date = dim_date.withColumn("date_key", date_format("full_date", "yyyyMMdd").cast("int"))
dim_date = dim_date.withColumn("year", year("full_date")).withColumn("month", month("full_date")).withColumn("day", dayofmonth("full_date"))

dim_customer.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_dim_customer")
dim_product.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_dim_product")
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_dim_date")

o = good_orders.alias("o")
c = dim_customer.alias("c")
p = dim_product.alias("p")
d = dim_date.alias("d")
fact = o.join(c, (col("o.customer_id") == col("c.customer_id")) & (col("o.order_ts") >= col("c.valid_from")) & ((col("o.order_ts") < col("c.valid_to")) | col("c.valid_to").isNull()), "left")
fact = fact.join(p, col("o.product_id") == col("p.product_id"), "left")
fact = fact.join(d, to_date(col("o.order_ts")) == col("d.full_date"), "left")
fact = fact.select(col("o.order_line_id"), col("o.order_id"), col("o.order_ts"), col("d.date_key"), col("c.customer_sk"), col("o.customer_id"), col("p.product_sk"), col("o.product_id"), col("o.quantity"), col("o.unit_price"), (col("o.quantity") * col("o.unit_price")).alias("gross_sales"))
fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.gold_fact_order_line")

# COMMAND ----------

# Print the result counts. Tables are ready to query from Power BI.
print("Bronze customers:", spark.table(f"{catalog}.{schema}.bronze_customer_changes").count())
print("Bronze orders:", spark.table(f"{catalog}.{schema}.bronze_order_lines").count())
print("Silver customers:", good_customers.count())
print("Silver orders:", good_orders.count())
print("Quarantined rows:", bad_customers.count() + bad_orders.count())
print("Gold customer versions:", dim_customer.count())
print("Gold current customers:", dim_customer.filter(col("is_current")).count())
print("Gold fact rows:", fact.count())
print("Gross sales:", fact.selectExpr("sum(gross_sales) AS total").first()["total"])

