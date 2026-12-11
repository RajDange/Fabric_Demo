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
# META     },
# META     "environment": {}
# META   }
# META }

# MARKDOWN ********************

# # 01 · Bronze: land the raw data as-is
# **Rule of Bronze:** keep it exactly like the source. No fixing, no filtering.
# We only add two audit columns: *when* we loaded it and *from which file*.
# 
# > Before running: attach the lakehouse `lh_demomart` (left panel → Add data items → Lakehouse).

# CELL ********************

from pyspark.sql import functions as F

RAW_PATH = "Files/raw"          # the pipeline drops the CSV files here
TABLES = ["orders", "customers", "products"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read one file to see what we got. Everything is read as text (no inferSchema) on purpose.
raw_orders = spark.read.option("header", True).csv(f"{RAW_PATH}/orders.csv")
display(raw_orders.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Ask the audience:** look at `order_date` and `quantity`. Can you spot anything strange?

# CELL ********************

for t in TABLES:
    df = (spark.read.option("header", True).csv(f"{RAW_PATH}/{t}.csv")
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.col("_metadata.file_name")))
    df.write.mode("overwrite").format("delta").saveAsTable(f"bronze_{t}")
    print(f"bronze_{t}: {df.count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
