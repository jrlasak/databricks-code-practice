# Databricks notebook source
# MAGIC %md
# MAGIC # Names and paths
# MAGIC The setup pulls these in with `%run ./variables`. There is nothing to run or change here.

# COMMAND ----------

CATALOG_NAME = "kettlemoss_shop"

# Where the shop's files arrive
LANDING_PATH = f"/Volumes/{CATALOG_NAME}/landing/events"

# Where the pipeline keeps its checkpoints
CHECKPOINT_PATH = f"/Volumes/{CATALOG_NAME}/landing/checkpoints"

# Used while the setup writes the files, and removed afterwards
WORK_PATH = f"{CHECKPOINT_PATH}/setup_work"
