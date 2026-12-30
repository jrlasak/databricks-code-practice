# Databricks notebook source
# MAGIC %md
# MAGIC # Worked solution
# MAGIC **Build an ingestion pipeline that anybody can run again on any night**
# MAGIC
# MAGIC Try the hint of an objective first. Then open the solution of that one objective here, and leave the rest for later.
# MAGIC
# MAGIC This notebook is for reading. Every solution is commented out: copy the cell into `01_Your_Solution`, select everything below its first line and uncomment it once.
# MAGIC
# MAGIC This is one good way among several. If yours is different and `99_Validate` passes it, yours is right too.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 1: load each file once
# MAGIC `append` adds whatever it is given. Last night's load gives it the whole folder every time, so a second run doubles the table. It would go wrong without a rerun too: the next night it loads yesterday's files again. Loading only today's files fixes that, but a rerun still loads them twice.
# MAGIC
# MAGIC So the load has to remember which files it has read. Auto Loader does that in its checkpoint. `availableNow` reads everything new and then stops, and `awaitTermination()` makes the notebook wait for that.
# MAGIC
# MAGIC With files from real customers, keep Auto Loader's `_rescued_data` column in bronze too: a value that does not fit its column's type lands there.

# COMMAND ----------

# ✅ SOLUTION: Objective 1
# from pyspark.sql import functions as F
#
# (spark.readStream.format("cloudFiles")
#     .option("cloudFiles.format", "parquet")
#     .option("cloudFiles.schemaLocation", f"{STATE_PATH}/bronze_schema")
#     .load(LANDING_USAGE)
#     .select("event_id", "account_id", "meter", "entry_type", "quantity", "unit_price_cents", "usage_date", "sent_at",
#             F.col("_metadata.file_name").alias("source_file"))
#     .writeStream.outputMode("append").trigger(availableNow=True)
#     .option("checkpointLocation", f"{STATE_PATH}/bronze")
#     .toTable(BRONZE_TABLE)
#     .awaitTermination())

# COMMAND ----------

# MAGIC %md
# MAGIC **The other good answer, in SQL,** is `COPY INTO`. It keeps its list of loaded files with the table, so there is no checkpoint to look after. Create the table first, with every column. `_metadata.file_name` gives you the name of the file. The next cell runs two statements from Python. If you use SQL cells, give each statement a cell of its own, without the Python around it, and write the names in full.
# MAGIC
# MAGIC A full reload with `overwrite` is just as right here. It has nothing to remember, because it replaces the table with what is in the folder. But it gets slower with every night of files. And when somebody clears old files out of the folder, the next reload drops those nights from the table too.

# COMMAND ----------

# ✅ SOLUTION: Objective 1, the other good answer
# spark.sql(f"""
#     CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
#         event_id STRING,
#         account_id STRING,
#         meter STRING,
#         entry_type STRING,
#         quantity BIGINT,
#         unit_price_cents BIGINT,
#         usage_date DATE,
#         sent_at TIMESTAMP,
#         source_file STRING
#     )
# """)
#
# spark.sql(f"""
#     COPY INTO {BRONZE_TABLE}
#     FROM (
#         SELECT event_id, account_id, meter, entry_type, quantity, unit_price_cents, usage_date, sent_at,
#                _metadata.file_name AS source_file
#         FROM '{LANDING_USAGE}'
#     )
#     FILEFORMAT = PARQUET
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The stop cell
# MAGIC You do not write this one. It stays between the load and silver, and here it is in case you need it back.

# COMMAND ----------

# ✅ SOLUTION: the stop cell
# # The check stops the job here once
# import os
#
# if os.path.exists(STOP_FILE):
#     os.remove(STOP_FILE)
#     raise RuntimeError("Stopped on purpose by 99_Validate, after bronze. Your code did not cause this. Run the notebook again.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 2: one row for each event
# MAGIC Rows without an account cannot go on an invoice, so they stay in bronze. Credits do go into silver: they are negative because they give money back.
# MAGIC
# MAGIC A MERGE compares each incoming row with the table, not with the other incoming rows. When the table is empty, both copies of a repeated event find no match, and both go in without an error. That is why the query inside `USING` picks one row per event first.
# MAGIC
# MAGIC In delivery 1 the copies of an event are the same in all eight columns. So it does not matter which one stays.

# COMMAND ----------

# ✅ SOLUTION: Objective 2
# spark.sql(f"""
#     CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
#         event_id STRING,
#         account_id STRING,
#         meter STRING,
#         entry_type STRING,
#         quantity BIGINT,
#         unit_price_cents BIGINT,
#         usage_date DATE,
#         sent_at TIMESTAMP
#     )
# """)
#
# spark.sql(f"""
#     MERGE INTO {SILVER_TABLE} t
#     USING (
#         SELECT event_id, account_id, meter, entry_type, quantity, unit_price_cents, usage_date, sent_at
#         FROM {BRONZE_TABLE}
#         WHERE account_id IS NOT NULL
#         QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY source_file) = 1
#     ) s
#     ON t.event_id = s.event_id
#     WHEN NOT MATCHED THEN INSERT *
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 3: the right quantity
# MAGIC Some rows with a known `event_id` are repeats, others are corrections with another `quantity` and a later `sent_at`. Counting ids cannot tell them apart: the count is right whichever row you keep.
# MAGIC
# MAGIC The MERGE below takes the place of the one in Objective 2. The `CREATE TABLE` above it stays. Two things changed:
# MAGIC
# MAGIC - `ORDER BY sent_at DESC` keeps the newest version of the event. Before, the first one by file name stayed.
# MAGIC - `WHEN MATCHED AND s.sent_at > t.sent_at` is new. It lets a row change an event that is already in silver, but only when the row is newer.

# COMMAND ----------

# ✅ SOLUTION: Objective 3
# spark.sql(f"""
#     MERGE INTO {SILVER_TABLE} t
#     USING (
#         SELECT event_id, account_id, meter, entry_type, quantity, unit_price_cents, usage_date, sent_at
#         FROM {BRONZE_TABLE}
#         WHERE account_id IS NOT NULL
#         QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY sent_at DESC) = 1
#     ) s
#     ON t.event_id = s.event_id
#     WHEN MATCHED AND s.sent_at > t.sent_at THEN UPDATE SET *
#     WHEN NOT MATCHED THEN INSERT *
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC **The other good answer** is a rebuild: it writes all of silver again on every run, as in the cell below. When you change a rule, the next run applies it to old rows too. Prefer the rebuild while the table is small enough to write every night. Prefer the MERGE when the table is too big for that, or when other jobs read only what changed in silver.

# COMMAND ----------

# ✅ SOLUTION: Objective 3, the other good answer
# spark.sql(f"""
#     CREATE OR REPLACE TABLE {SILVER_TABLE} AS
#     SELECT event_id, account_id, meter, entry_type, quantity, unit_price_cents, usage_date, sent_at
#     FROM {BRONZE_TABLE}
#     WHERE account_id IS NOT NULL
#     QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY sent_at DESC) = 1
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Objective 4: a night you have not seen
# MAGIC There is no new code here. The MERGE of Objective 3 settles it, and so does the rebuild.
# MAGIC
# MAGIC Delivery 3 brings back old versions of events that were corrected the day before. The file is the newest, the row in it is not. Here is one of them, `ev_0013674f`:
# MAGIC
# MAGIC | Files of | `quantity` in the file | `sent_at` in the file | `quantity` in silver afterwards |
# MAGIC |---|---|---|---|
# MAGIC | 2 March | 55 | 2026-03-01 16:44:39 | 55 |
# MAGIC | 3 March | 50 | 2026-03-02 19:33:57 | 50 |
# MAGIC | 4 March | 55 | 2026-03-01 16:44:39 | 50 |
# MAGIC
# MAGIC Both the MERGE and the rebuild compare `sent_at` and never look at which file came last. So the third row changes nothing.
# MAGIC
# MAGIC The run after the stop puts things right because silver reads all of `bronze_usage`. A silver step that takes only the rows its own run loaded would miss that night. The files are in bronze already, so the next run loads nothing new and has nothing to pass on.

# COMMAND ----------

# MAGIC %md
# MAGIC ## The last step: gold
# MAGIC You got this cell with the lab. It is safe to run again because it replaces the table.

# COMMAND ----------

# ✅ SOLUTION: the gold cell
# # The job's last step: what each account owes per day
# if spark.catalog.tableExists(SILVER_TABLE):
#     spark.sql(f"""
#         CREATE OR REPLACE TABLE {GOLD_TABLE} AS
#         SELECT account_id, usage_date, COUNT(*) AS events, SUM(quantity * unit_price_cents) AS amount_cents
#         FROM {SILVER_TABLE}
#         GROUP BY account_id, usage_date
#     """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Before you use this at work
# MAGIC The objectives do not ask for any of this. Your own job will, and so may an interviewer.
# MAGIC
# MAGIC - **What it costs.** With the MERGE, a run without new files writes nothing to `silver_usage`, but it still reads all of `bronze_usage`. When that takes too long, let silver read only what is new: stream from `bronze_usage` with its own checkpoint, and run the same MERGE for each batch. The checkpoint survives a stop. This works only if bronze just gains rows, so not with one you overwrite.
# MAGIC - **A stop in the middle of a write.** The check stops the job between two steps. A stop during a step does no harm either. A MERGE, a `COPY INTO` or a table replace takes effect completely or not at all, and Auto Loader goes on from its checkpoint.
# MAGIC - **One run at a time.** Keep the job's maximum concurrent runs at 1, and start a rerun from the job, not from the open notebook. Then two runs never overlap.
# MAGIC - **When a file comes again under its old name.** The load remembers which files it read, not what was in them. If a customer replaces a file you have already loaded, Auto Loader and `COPY INTO` both skip it, and the run is still green. Ask for corrected files under a new name.
# MAGIC - **When the clock is wrong.** The newest `sent_at` wins only as long as the sender's clock is right. A server whose clock says next year wins until next year. Ask the sender for a version number when you can get one.
# MAGIC - **After the 5th.** Last month's invoices are final, but this notebook still accepts corrections for that month, and gold then differs from the invoice. Agree with the billing team what happens then. You could propose that the closed month stays as it is and the difference goes on the next invoice.
# MAGIC - **When two versions have the same time.** No event here has two versions with the same `sent_at`. Check that on your own data with the query below. If it returns rows, the time alone cannot decide, and two runs may keep different rows.

# COMMAND ----------

# ✅ SOLUTION: a check for equal times
# display(spark.sql(f"""
#     SELECT event_id, sent_at
#     FROM {BRONZE_TABLE}
#     GROUP BY event_id, sent_at
#     HAVING COUNT(DISTINCT STRUCT(account_id, meter, entry_type, quantity, unit_price_cents, usage_date)) > 1
# """))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Our answers to the three questions
# MAGIC
# MAGIC ## 1. Why the total moved
# MAGIC The total went from 20,848,884 to 34,937,499 cents. These two amounts add up to the difference:
# MAGIC
# MAGIC | | Cents |
# MAGIC |---|---|
# MAGIC | New events | 14,184,395 |
# MAGIC | Corrections | -95,780 |
# MAGIC | Together | 14,088,615 |
# MAGIC
# MAGIC The query below takes the newest version of each event in the files up to 2 March, then in the files up to 3 March, and compares the two. The result is the same for the MERGE and for the rebuild, because both leave bronze alone.

# COMMAND ----------

# ✅ SOLUTION: question 1
# display(spark.sql(f"""
#     WITH versions AS (
#         SELECT event_id, quantity * unit_price_cents AS cents, sent_at, source_file
#         FROM {BRONZE_TABLE}
#         WHERE account_id IS NOT NULL
#     ),
#     up_to_2_march AS (
#         SELECT event_id, MAX_BY(cents, sent_at) AS cents
#         FROM versions
#         WHERE source_file < 'usage_2026-03-03'
#         GROUP BY event_id
#     ),
#     up_to_3_march AS (
#         SELECT event_id, MAX_BY(cents, sent_at) AS cents
#         FROM versions
#         WHERE source_file < 'usage_2026-03-04'
#         GROUP BY event_id
#     )
#     SELECT CASE WHEN o.event_id IS NULL THEN 'new events' ELSE 'corrections' END AS line,
#            SUM(n.cents - COALESCE(o.cents, 0)) AS cents
#     FROM up_to_3_march n
#     LEFT JOIN up_to_2_march o ON n.event_id = o.event_id
#     GROUP BY 1
# """))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What nobody can be billed for
# MAGIC It is 332,908 cents, or $3,329.08, on 2,800 events. Tell the team that sets up accounts, because somebody still has to bill it. The files do not say why the account is missing. A likely cause is a server that sent usage before the account was set up.

# COMMAND ----------

# ✅ SOLUTION: question 2
# display(spark.sql(f"""
#     SELECT COUNT(*) AS events, SUM(quantity * unit_price_cents) AS cents
#     FROM {BRONZE_TABLE}
#     WHERE account_id IS NULL
# """))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A decision and its number
# MAGIC Your decision may be a different one. Here is ours for each of the two silver solutions.
# MAGIC
# MAGIC **For the MERGE:** we let silver read all of bronze. We rejected a silver that takes only the rows its own run loaded. The number: after the stopped night it would hold 296,400 events instead of 416,400.
# MAGIC
# MAGIC **For the rebuild:** we write all of silver again every night. We rejected the MERGE that compares `sent_at`. The number: 416,400 rows, all of silver after delivery 3. That is small enough to write every night, and a changed rule then reaches the old rows on the next run. The MERGE would write only 123,000: 120,000 new events and 3,000 corrections.
