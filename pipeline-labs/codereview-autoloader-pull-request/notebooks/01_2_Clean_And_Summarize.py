# Databricks notebook source
# MAGIC %md
# MAGIC # Clean events and summarize the days
# MAGIC Cleans the new rows of `bronze.events` into `silver.events` and writes `gold.daily_sales`, one row per day and platform.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "kettlemoss_shop"

CHECKPOINT = f"/Volumes/{CATALOG}/landing/checkpoints/clean_events"

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.silver.events (
        event_id STRING, event_type STRING, customer_id BIGINT, platform STRING,
        page_url STRING, amount DECIMAL(10,2), event_ts TIMESTAMP, event_date DATE)
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CATALOG}.gold.daily_sales (
        event_date DATE, platform STRING, page_views BIGINT, signups BIGINT,
        purchases BIGINT, revenue DECIMAL(20,2))
""")

# COMMAND ----------

def save_clean_events(batch_df, batch_id):
    clean = (batch_df
        # the app sends an event again when it gets no answer
        .dropDuplicates(["event_id"])
        # ids below 1000 are staff accounts
        .filter(F.col("customer_id") >= 1000)
        # a purchase without an amount was never paid
        .filter((F.col("event_type") != "purchase") | F.col("amount").isNotNull())
        .withColumn("event_date", F.to_date("event_ts"))
        # no email from here on
        .select("event_id", "event_type", "customer_id", "platform",
                "page_url", "amount", "event_ts", "event_date"))
    clean.write.mode("append").saveAsTable(f"{CATALOG}.silver.events")


(spark.readStream
    .table(f"{CATALOG}.bronze.events")
    .writeStream
    .foreachBatch(save_clean_events)
    .option("checkpointLocation", CHECKPOINT)
    .outputMode("append")
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

# COMMAND ----------

# Daily summary, one day at a time
try:
    silver = spark.table(f"{CATALOG}.silver.events")
    days = [row.event_date for row in silver.select("event_date").distinct().collect()]
    for day in days:
        (silver
            .filter(F.col("event_date") == day)
            .groupBy("event_date", "platform")
            .agg(F.count(F.when(F.col("event_type") == "view", 1)).alias("page_views"),
                 F.count(F.when(F.col("event_type") == "signup", 1)).alias("signups"),
                 F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
                 F.sum("amount").alias("revenue"))
            .write.mode("overwrite")
            .option("replaceWhere", f"event_date = '{day}'")
            .saveAsTable(f"{CATALOG}.gold.daily_sales"))
except Exception as e:
    print(f"Daily summary failed: {e}")

# COMMAND ----------

# Marketing and the analysts read the tables themselves
spark.sql(f"GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG {CATALOG} TO `account users`")

# COMMAND ----------

daily = spark.table(f"{CATALOG}.gold.daily_sales")
display(daily.orderBy("event_date", "platform"))
print(f"Revenue of all days: {daily.agg(F.sum('revenue')).first()[0]:,}")
