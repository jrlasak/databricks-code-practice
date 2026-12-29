# Databricks notebook source
# MAGIC %md
# MAGIC # Setup
# MAGIC Run all cells, and read the incident report in `README.md` while they run.
# MAGIC
# MAGIC This notebook creates the catalog `tansyfold_walls` with six tables. The last cell says whether everything is there.
# MAGIC
# MAGIC Running it again is safe. It rebuilds the six tables and leaves your own work in the schema `repair` alone.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in ["bronze", "silver", "gold", "ops", "repair"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"USE CATALOG {CATALOG}")
print(f"Catalog {CATALOG} and its five schemas are there.")

# COMMAND ----------

# MAGIC %run ./data_generator

# COMMAND ----------

# MAGIC %md
# MAGIC ## Is everything there?
# MAGIC The next cell counts the rows of all six tables. When every count is right, it prints `Ready`.

# COMMAND ----------

EXPECTED_ROWS = {
    ORDERS_RAW: 71332,
    ORDERS: 60186,
    DAILY_REVENUE: 58,
    STOCK_LEVELS: 2400,
    PIPELINE_RUNS: 4189,
    TABLE_HISTORY: 4311,
}

wrong = None
for table, expected in EXPECTED_ROWS.items():
    rows = spark.table(table).count()
    print(f"{table}: {rows:,} (expect {expected:,})")
    if rows != expected and wrong is None:
        wrong = f"{table} has {rows:,} rows instead of {expected:,}"

print()
if wrong is None:
    print("Ready. Open 01_Investigation.")
else:
    print(f"Not ready: {wrong}. Run this notebook again from the top. "
          "That is safe: it rebuilds the six tables and leaves repair alone.")
