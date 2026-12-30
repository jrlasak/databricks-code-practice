# Databricks notebook source
# MAGIC %md
# MAGIC # Set up the lab
# MAGIC Choose **Run all**. It takes a few minutes. Read the pull request in the README while it runs.
# MAGIC
# MAGIC You get the catalog `kettlemoss_shop`, the 14 files the shop wrote from 2 to 8 March 2026, and the empty schemas `bronze`, `silver` and `gold`. The pipeline you review fills them.
# MAGIC
# MAGIC **Running this again means starting over.** It drops the tables of the pipeline, clears its checkpoints and writes the files again. Your review in `02_Review_Template` stays as it is.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %run ./data_generator

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG_NAME}.landing.events")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG_NAME}.landing.checkpoints")

for schema in ("bronze", "silver", "gold"):
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG_NAME}.{schema} CASCADE")
    spark.sql(f"CREATE SCHEMA {CATALOG_NAME}.{schema}")

empty_volume(CHECKPOINT_PATH)
empty_volume(LANDING_PATH)
write_files()

landed = spark.read.text(LANDING_PATH).select(F.col("_metadata.file_name").alias("file_name"))
print(f"Files landed: {len(dbutils.fs.ls(LANDING_PATH))} (expect 14)")
print(f"Lines in the files: {landed.count():,} (expect 199,428)")

# COMMAND ----------

# MAGIC %md
# MAGIC The next cell lists the 14 files and how many lines each one has. There is one file per platform and night. The date in the name is the day the file was collected. The nightly job would load that file at 02:00 the next morning.

# COMMAND ----------

display(landed.groupBy("file_name").agg(F.count("*").alias("lines")).orderBy("file_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC Next, read the pull request in the README if you have not yet. Then run `01_1_Load_Events` and `01_2_Clean_And_Summarize`, in this order.
