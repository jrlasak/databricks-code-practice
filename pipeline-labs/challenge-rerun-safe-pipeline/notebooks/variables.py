# Databricks notebook source
# MAGIC %md
# MAGIC # Names and paths
# MAGIC Every notebook pulls these in with `%run ./variables`. There is nothing to run or change here.

# COMMAND ----------

CATALOG_NAME = "tallyquay_billing"
BILLING_SCHEMA = f"{CATALOG_NAME}.billing"

# Where the files arrive
LANDING_USAGE = f"/Volumes/{CATALOG_NAME}/landing/files/landing/usage"
LANDING_VOIDS = f"/Volumes/{CATALOG_NAME}/landing/files/landing/voids"
VOID_SCHEMA = "event_id STRING, voided_at TIMESTAMP, reason STRING"

# The tables your notebook builds
BRONZE_TABLE = f"{BILLING_SCHEMA}.bronze_usage"
SILVER_TABLE = f"{BILLING_SCHEMA}.silver_usage"
GOLD_TABLE = f"{BILLING_SCHEMA}.gold_daily_charges"

# Everything a load keeps outside its table goes under this folder
STATE_PATH = f"/Volumes/{CATALOG_NAME}/landing/files/state"

# Used by the setup and the check
OUTBOX = f"/Volumes/{CATALOG_NAME}/landing/files/outbox"
STOP_FILE = f"/Volumes/{CATALOG_NAME}/landing/files/check/stop_after_bronze"
