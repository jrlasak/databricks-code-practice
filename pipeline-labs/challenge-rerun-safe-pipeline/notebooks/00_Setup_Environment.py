# Databricks notebook source
# MAGIC %md
# MAGIC # Set up the lab
# MAGIC Choose **Run all**. It takes a few minutes.
# MAGIC
# MAGIC You get the catalog `tallyquay_billing` with an empty schema `billing`, and the files of the first delivery in the landing folder. The tables are yours to build.
# MAGIC
# MAGIC **Running this again means starting over with delivery 1.** It clears the tables, the files and `STATE_PATH`, the folder where your load can keep a checkpoint. It never touches your code.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %run ./data_generator

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG_NAME}.landing.files")

create_deliveries()
start_over()
land(1)

landed = spark.read.parquet(LANDING_USAGE)
print(f"Delivery 1 landed: {landed.count():,} rows in {len(file_names(LANDING_USAGE))} files")

# COMMAND ----------

# MAGIC %md
# MAGIC You should see `Delivery 1 landed: 180,000 rows in 4 files`. Below are the files, with the rows in each.

# COMMAND ----------

display(landed
    .select(F.col("_metadata.file_name").alias("source_file"))
    .groupBy("source_file").count()
    .orderBy("source_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC Next, open `01_Your_Solution` and start with Objective 1.
