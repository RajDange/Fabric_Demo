# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "0ae43f32-32ff-4e87-92e4-3e44329acf84",
# META       "default_lakehouse_name": "LH_Demo",
# META       "default_lakehouse_workspace_id": "960e8252-a033-477e-a6a0-d8e3241e4313",
# META       "known_lakehouses": [
# META         {
# META           "id": "0ae43f32-32ff-4e87-92e4-3e44329acf84"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 03 · Gold: business-ready star schema
# One fact table (what happened) surrounded by dimensions (who, what, when).
# This is what Power BI reads through Direct Lake.

# CELL ********************

from pyspark.sql import functions as F

orders = spark.read.table("silver_orders")
products = spark.read.table("silver_products")
customers = spark.read.table("silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact_sales = (orders.join(products.select("product_id", "unit_price"), "product_id")
    .withColumn("gross_amount", F.col("quantity") * F.col("unit_price"))
    .withColumn("discount_amount", F.round(F.col("gross_amount") * F.col("discount_pct") / 100, 2))
    .withColumn("net_amount", F.col("gross_amount") - F.col("discount_amount"))
    .withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
    .select("order_id", "date_key", "order_date", "customer_id", "product_id",
            "channel", "payment_method", "quantity", "unit_price",
            "gross_amount", "discount_amount", "net_amount"))

fact_sales.write.mode("overwrite").format("delta").saveAsTable("gold_fact_sales")
display(fact_sales.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Date dimension with the Indian financial year (April → March)

# CELL ********************

bounds = orders.agg(F.min("order_date").alias("lo"), F.max("order_date").alias("hi")).first()

dim_date = (spark.sql(f"SELECT explode(sequence(DATE'{bounds.lo}', DATE'{bounds.hi}')) AS date")
    .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("date"))
    .withColumn("month_no", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMM"))
    .withColumn("weekday", F.date_format("date", "EEE"))
    .withColumn("fy_start", F.when(F.month("date") >= 4, F.year("date")).otherwise(F.year("date") - 1))
    .withColumn("fiscal_year", F.concat(F.lit("FY"), (F.col("fy_start") + 1).cast("string").substr(3, 2)))
    .withColumn("fiscal_month_no", ((F.month("date") + 8) % 12) + 1)
    .drop("fy_start"))

dim_date.write.mode("overwrite").format("delta").saveAsTable("gold_dim_date")
customers.write.mode("overwrite").format("delta").saveAsTable("gold_dim_customer")
products.write.mode("overwrite").format("delta").saveAsTable("gold_dim_product")
print("Gold layer ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Quick sanity check in SQL — same data, different language
display(spark.sql("""
    SELECT p.category, ROUND(SUM(f.net_amount)) AS net_sales, COUNT(DISTINCT f.order_id) AS orders
    FROM gold_fact_sales f JOIN gold_dim_product p ON f.product_id = p.product_id
    GROUP BY p.category ORDER BY net_sales DESC
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
