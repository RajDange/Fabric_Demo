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

# # 02 · Silver: clean, standardise, validate
# Bronze has planted problems. Silver fixes what can be fixed and **quarantines** what cannot,
# so bad rows are never silently dropped.

# CELL ********************

from pyspark.sql import functions as F

orders = spark.read.table("bronze_orders")
print(f"Bronze order lines: {orders.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Fix 1 · Duplicates
# **Predict first:** how many rows will disappear?

# CELL ********************

business_cols = [c for c in orders.columns if not c.startswith("_")]
orders_dedup = orders.dropDuplicates(business_cols)
print(f"Removed {orders.count() - orders_dedup.count():,} exact duplicates")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Fix 2 · Two date formats in one column
# Some rows are `2025-09-27`, some are `27/09/2025`. Try both formats, keep whichever works.
# `try_to_timestamp` returns NULL instead of failing when a format doesn't match.

# CELL ********************

orders_typed = (orders_dedup
    .withColumn("order_date_clean", F.coalesce(
        F.expr("to_date(try_to_timestamp(order_date, 'yyyy-MM-dd'))"),
        F.expr("to_date(try_to_timestamp(order_date, 'dd/MM/yyyy'))")))
    .withColumn("quantity_clean", F.expr("try_cast(quantity AS INT)"))
    .withColumn("discount_pct", F.col("discount_pct").cast("int")))

display(orders_typed.filter(F.col("order_date").contains("/"))
        .select("order_date", "order_date_clean").limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Fix 3 · Validation rules → good rows vs quarantine
# Each rule writes a reason. A row with any reason goes to `silver_orders_rejected`.

# CELL ********************

valid_products = spark.read.table("bronze_products").select("product_id").distinct()
valid_products = valid_products.withColumn("_product_ok", F.lit(True))

checked = (orders_typed.join(valid_products, "product_id", "left")
    .withColumn("reject_reason", F.concat_ws("; ",
        F.when(F.col("order_date_clean").isNull(), F.lit("bad date")),
        F.when(F.col("quantity_clean").isNull(), F.lit("quantity missing or not a number")),
        F.when(F.col("quantity_clean") <= 0, F.lit("quantity not positive")),
        F.when(F.col("_product_ok").isNull(), F.lit("unknown product")))))

good = checked.filter(F.col("reject_reason") == "")
bad = checked.filter(F.col("reject_reason") != "")

display(bad.groupBy("reject_reason").count().orderBy(F.desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_orders = good.select(
    "order_id",
    F.col("order_date_clean").alias("order_date"),
    "customer_id", "product_id",
    F.col("quantity_clean").alias("quantity"),
    "discount_pct", "channel", "payment_method")

silver_orders.write.mode("overwrite").format("delta").saveAsTable("silver_orders")
bad.drop("_product_ok").write.mode("overwrite").format("delta").saveAsTable("silver_orders_rejected")
print(f"silver_orders: {silver_orders.count():,} | rejected: {bad.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Fix 4 · Customers: one city, many spellings
# `Bangalore`, `bengaluru `, ` BENGALURU` should all be **Bengaluru**.

# CELL ********************

customers = spark.read.table("bronze_customers")
display(customers.groupBy("city").count().orderBy("city"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

OLD_NAMES = {"Bangalore": "Bengaluru", "Bombay": "Mumbai",
             "New Delhi": "Delhi", "Madras": "Chennai"}

silver_customers = (customers
    .withColumn("city", F.initcap(F.trim("city")))
    .replace(OLD_NAMES, subset=["city"])
    .withColumn("signup_date", F.to_date("signup_date"))
    .drop("_ingested_at", "_source_file"))

display(silver_customers.groupBy("city").count().orderBy("city"))
silver_customers.write.mode("overwrite").format("delta").saveAsTable("silver_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_products = (spark.read.table("bronze_products")
    .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    .drop("_ingested_at", "_source_file"))
silver_products.write.mode("overwrite").format("delta").saveAsTable("silver_products")
print("Silver layer ready")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
