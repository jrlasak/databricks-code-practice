# Databricks notebook source
# MAGIC %md
# MAGIC # Build the nightly notebook
# MAGIC Every night this notebook turns the usage files of Tallyquay's customers into what each account owes per day. Last night's version ran twice, and every account owed twice as much. Make yours a notebook that anybody can run again on any night.
# MAGIC
# MAGIC **Time:** about 1.5 hours. You are done when `99_Validate` shows all four objectives as `passed`.
# MAGIC
# MAGIC Each run takes what is in the landing folder and brings all three tables up to date. The data has problems, and finding them is part of the job.
# MAGIC
# MAGIC **What you build:** `BRONZE_TABLE` (`bronze_usage`), `SILVER_TABLE` (`silver_usage`) and `GOLD_TABLE` (`gold_daily_charges`). Extra columns are fine in all three.
# MAGIC
# MAGIC **The rules:**
# MAGIC
# MAGIC - Every table goes into the schema `billing`. The names in `variables` already say so.
# MAGIC - Anything a load keeps outside its table, such as a checkpoint or a list of files, goes under `STATE_PATH`. If your load keeps nothing outside its table, leave that folder empty.
# MAGIC - A load has to finish before the next cell starts, because `99_Validate` runs the cells without a pause.
# MAGIC - Delete cells that only look at data when you are done with them. `99_Validate` runs them too, and that costs time.
# MAGIC - SQL cells are fine. Replace the comment in the empty cell with `%sql`, and write names and paths in full: `tallyquay_billing.billing.bronze_usage`, `/Volumes/tallyquay_billing/landing/files/landing/usage`. You find the other names in `variables`.
# MAGIC
# MAGIC **Changed how you load?** Run `00_Setup_Environment` again. It clears tables, files and state, never your code.
# MAGIC
# MAGIC **What comes in:** Parquet files in `LANDING_USAGE`, four per night, named like `usage_2026-03-02_1.parquet`. The date is the morning the files arrived. Delivery 1 is the job's first night and brings three days of usage.
# MAGIC
# MAGIC | Column | Type | What it is |
# MAGIC |---|---|---|
# MAGIC | `event_id` | STRING | id of the event, unique across all customers. A credit is an event of its own, with its own id |
# MAGIC | `account_id` | STRING | the account that pays, `acct_0001` to `acct_0400` |
# MAGIC | `meter` | STRING | `api_calls`, `storage_gb` or `emails_sent` |
# MAGIC | `entry_type` | STRING | `usage`, or `credit` for money given back |
# MAGIC | `quantity` | BIGINT | units used. A credit is negative |
# MAGIC | `unit_price_cents` | BIGINT | price per unit in cents: 1, 2 or 3 |
# MAGIC | `usage_date` | DATE | the day the account is billed for |
# MAGIC | `sent_at` | TIMESTAMP | when the customer's server first sent this version of the event. The same row sent again keeps its old `sent_at` |
# MAGIC
# MAGIC From delivery 2 on, files also arrive in `LANDING_VOIDS`. You do not need them for the four objectives.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 1: load each file once
# MAGIC
# MAGIC ### First, see last night's load go wrong
# MAGIC The cell below is the load that ran last night.
# MAGIC
# MAGIC 1. Run it and count the rows of `bronze_usage`.
# MAGIC 2. Write down how many rows you expect after a second run.
# MAGIC 3. Run it again and count.

# COMMAND ----------

# Last night's load
from pyspark.sql import functions as F

(spark.read.parquet(LANDING_USAGE)
    .withColumn("source_file", F.col("_metadata.file_name"))
    .write.mode("append")
    .saveAsTable(BRONZE_TABLE))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your task
# MAGIC Your load puts every row of the files in `LANDING_USAGE` into `bronze_usage` once. If the files hold the same event twice, bronze keeps both rows. After delivery 1 that is 180,000 rows, however often the load runs.
# MAGIC
# MAGIC The table has the eight columns of the files and `source_file` (STRING), the name of the file without its path.
# MAGIC
# MAGIC 1. Delete the cell with last night's load. It also holds the import of `F`, so write that line into your own cell if you use `F`.
# MAGIC 2. Run `00_Setup_Environment` once, to clear what the old load wrote.
# MAGIC 3. Write your own load in the cells below.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint</summary>
# MAGIC
# MAGIC What does the load know about the files it has already read?
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# MAGIC %md
# MAGIC ## The stop cell
# MAGIC `99_Validate` stops your job here once, the way a crash would, and then runs it again. When you run the notebook yourself, the cell does nothing. Leave it where it is: your load goes above it, silver and gold go below it.

# COMMAND ----------

# The check stops the job here once
import os

if os.path.exists(STOP_FILE):
    os.remove(STOP_FILE)
    raise RuntimeError("Stopped on purpose by 99_Validate, after bronze. Your code did not cause this. Run the notebook again.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 2: one row for each event
# MAGIC Bronze keeps everything the files brought. Now build `silver_usage` from it: one row for each event that can go on an invoice, with the eight columns of the files. The last cell of the job then builds `gold_daily_charges` from silver.
# MAGIC
# MAGIC `99_Validate` with `deliveries` = `1` tells you whether Objectives 1 and 2 hold so far.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint</summary>
# MAGIC
# MAGIC Compare the number of rows with the number of ids. Then look for rows you could not send anybody an invoice for.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 3: the right quantity
# MAGIC Land delivery 2 with `02_Next_Delivery` and run your notebook again. Afterwards `silver_usage` has to show each event with the quantity the account should be billed for now. All eight columns of an event have to come from the same row of the files.
# MAGIC
# MAGIC `99_Validate` with `deliveries` = `2` tells you whether it holds so far. If it does, leave the cell below empty. If not, change your cells above, or add code here.
# MAGIC
# MAGIC Before you go on, find one event in `bronze_usage` whose `quantity` changed between the two deliveries. Which line of your code picks the right row?
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint</summary>
# MAGIC
# MAGIC Take the ids that came in both deliveries and put their rows next to each other. What is different?
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 4: a night you have not seen
# MAGIC Delivery 3 comes tomorrow, and your notebook has to handle it the way you leave it today. That night the job stops after bronze, and somebody runs it again. A run may stop halfway, as long as the next one puts it right.
# MAGIC
# MAGIC In the end `silver_usage` has every event of delivery 3 that can go on an invoice, and an event whose bill did not change keeps the quantity it had.
# MAGIC
# MAGIC Run `99_Validate` with `deliveries` = `3` to find out. When something does not hold, your tables and the files of delivery 3 stay there for you to look at. Then change your cells above, or add code here.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint</summary>
# MAGIC
# MAGIC An id comes in for the third time. Which part of your code decides which row stays? And when the job stopped after bronze: which rows does your silver cell read on the next run?
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# MAGIC %md
# MAGIC ## The last step: gold
# MAGIC This cell is given. It builds `gold_daily_charges` from your `silver_usage`: one row per account and day.

# COMMAND ----------

# The job's last step: what each account owes per day
if spark.catalog.tableExists(SILVER_TABLE):
    spark.sql(f"""
        CREATE OR REPLACE TABLE {GOLD_TABLE} AS
        SELECT account_id, usage_date, COUNT(*) AS events, SUM(quantity * unit_price_cents) AS amount_cents
        FROM {SILVER_TABLE}
        GROUP BY account_id, usage_date
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC **The lab is done when `99_Validate` with `deliveries` = `3` shows all four objectives as `passed`.** What follows is a second part of about 1 hour, if you want it.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # When all four objectives pass
# MAGIC
# MAGIC ## The change request
# MAGIC Customers can now void an event, for example because it was test traffic or went to the wrong account. Voids arrive as Parquet files in `LANDING_VOIDS`, one row per voided event, and a void is final. A void can arrive before its event. Credits are never voided and stay as they are.
# MAGIC
# MAGIC | Column | Type | What it is |
# MAGIC |---|---|---|
# MAGIC | `event_id` | STRING | the usage event that is voided |
# MAGIC | `voided_at` | TIMESTAMP | when the customer voided it |
# MAGIC | `reason` | STRING | why |
# MAGIC
# MAGIC The folder is empty until delivery 2. Give the read a schema, and it works on the empty folder too:
# MAGIC
# MAGIC - **Python:** `VOID_SCHEMA` holds the schema for `spark.read`.
# MAGIC - **SQL:** `read_files('/Volumes/tallyquay_billing/landing/files/landing/voids', format => 'parquet', schema => 'event_id STRING, voided_at TIMESTAMP, reason STRING')`.
# MAGIC
# MAGIC `COPY INTO` needs at least one file. On the empty folder it fails with `COPY_INTO_SOURCE_SCHEMA_INFERENCE_FAILED`.
# MAGIC
# MAGIC Two things change in `gold_daily_charges`:
# MAGIC
# MAGIC - Leave the voided events out of `events` and `amount_cents`.
# MAGIC - Add a column `voided_events` (BIGINT): how many events of that account and day were voided.
# MAGIC
# MAGIC You decide whether the voided events stay in `silver_usage`. Before you start:
# MAGIC
# MAGIC - You may change any cell except the stop cell, even the given gold cell.
# MAGIC - The empty cell below runs after gold, so put anything gold needs above the gold cell.
# MAGIC - No account has a day on which every event was voided, so you can ignore that case.
# MAGIC
# MAGIC `99_Validate` checks this part as soon as gold has the column `voided_events`. The change request has no worked solution in `98_Solution`: when the check passes, yours is right.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint</summary>
# MAGIC
# MAGIC What does your notebook do with a void for an event it has never seen? And if you delete a voided event from `silver_usage`, what does the next run do when it reads `bronze_usage` again?
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Three questions
# MAGIC Answer them from the tables that `99_Validate` leaves after a full check with `deliveries` = `3`.
# MAGIC
# MAGIC 1. After delivery 1 the gold total was 20,848,884 cents, after delivery 2 it was 34,937,499. Both totals still include the voided events. Why did the total move? Work out two amounts from `bronze_usage`: what new events added, and what corrections changed. Together they have to match the difference to the cent.
# MAGIC 2. How many cents can nobody be billed for, because the event has no `account_id`? All three deliveries count. Who would you tell?
# MAGIC 3. Which decision was yours, what did you reject, and which number decided it? Where you leave out the voided events is a decision too.
# MAGIC
# MAGIC Our answers are at the end of `98_Solution`.

# COMMAND ----------

# MAGIC %md
# MAGIC **1.** New events: ... cents. Corrections: ... cents.
# MAGIC
# MAGIC **2.** ... cents. I would tell ...
# MAGIC
# MAGIC **3.** I decided ... I rejected ... The number: ...
