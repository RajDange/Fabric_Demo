# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # 99 · Reset the demo
# Drops every table the demo creates so you can rehearse from zero.
# The raw CSV files in `Files/raw` are kept.

# CELL ********************

prefixes = ("bronze_", "silver_", "gold_")
for t in spark.catalog.listTables():
    if t.name.startswith(prefixes):
        spark.sql(f"DROP TABLE IF EXISTS {t.name}")
        print("dropped", t.name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
