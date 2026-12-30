# Databricks notebook source
# MAGIC %md
# MAGIC # Land the next delivery
# MAGIC Choose **Run all** to land delivery 2. The first run also puts a `delivery` field at the top. For delivery 3, choose `3` there and run all again.
# MAGIC
# MAGIC The files of that night go into the landing folder. Your tables do not change until you run `01_Your_Solution`.
# MAGIC
# MAGIC Deliveries arrive in order: with `3` you also get delivery 2 if it is not there yet. Files that are already there stay as they are.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %run ./data_generator

# COMMAND ----------

dbutils.widgets.dropdown("delivery", "2", ["2", "3"])

# COMMAND ----------

chosen = int(dbutils.widgets.get("delivery"))

if not any(DELIVERIES[1]["day"] in name for name in file_names(LANDING_USAGE)):
    raise RuntimeError("Delivery 1 is not in the landing folder. Run 00_Setup_Environment first.")

for delivery in range(2, chosen + 1):
    copied = land(delivery)
    if not copied:
        print(f"Delivery {delivery} was already there.")
    elif delivery < chosen:
        print(f"Delivery {delivery} was missing and came first: {', '.join(copied)}")
    else:
        print(f"Delivery {delivery} landed: {', '.join(copied)}")

# COMMAND ----------

# MAGIC %md
# MAGIC All usage files in the landing folder, with the rows in each:

# COMMAND ----------

display(spark.read.parquet(LANDING_USAGE)
    .select(F.col("_metadata.file_name").alias("source_file"))
    .groupBy("source_file").count()
    .orderBy("source_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC Now run `01_Your_Solution` again.
