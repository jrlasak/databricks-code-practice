# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # 00_Setup: Catalog and Schema
# MAGIC Every round runs this notebook for you in its second cell (`%run ./00_Setup`), so you never run it by hand.
# MAGIC
# MAGIC **What it creates**, shared by all rounds:
# MAGIC - Catalog: `db_code`
# MAGIC - Schema: `live_interview`
# MAGIC
# MAGIC Each round's tables come from its own notebook in `setup/`.
# MAGIC
# MAGIC **Safe to rerun**: the catalog and schema are created with `IF NOT EXISTS`, so a rerun changes nothing you already have.

# COMMAND ----------

# Catalog and schema

CATALOG = "db_code"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.live_interview")

print(f"00_Setup complete. Catalog: {CATALOG}, schema: live_interview")
