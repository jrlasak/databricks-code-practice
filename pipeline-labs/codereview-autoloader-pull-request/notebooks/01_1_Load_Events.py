# Databricks notebook source
# MAGIC %md
# MAGIC # Load shop events
# MAGIC Loads the JSON files of the website and the app into `bronze.events`, as they are.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "kettlemoss_shop"

LANDING = f"/Volumes/{CATALOG}/landing/events"
CHECKPOINT = f"/Volumes/{CATALOG}/landing/checkpoints/load_events"

event_schema = """
    event_id STRING, event_type STRING, customer_id BIGINT, email STRING, platform STRING,
    app_version STRING, page_url STRING, amount DECIMAL(10,2), event_ts TIMESTAMP
"""

# COMMAND ----------

# Loads every file that is new since the last run
(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(event_schema)
    .load(LANDING)
    .withColumn("source_file", F.col("_metadata.file_name"))
    .writeStream
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.bronze.events")
    .awaitTermination())

# COMMAND ----------

display(spark.table(f"{CATALOG}.bronze.events").groupBy("source_file").count().orderBy("source_file"))
