# Databricks notebook source
# MAGIC %md
# MAGIC # The investigation
# MAGIC It is Thursday 5 March 2026, 09:15. You are the data engineer on call at Tansyfold Walls, and Maren Holt, VP of Sales, writes to you:
# MAGIC
# MAGIC > Revenue on the dashboard is down 40% since yesterday. Nobody here can explain it, and I present these numbers at 10:00. Is this real?
# MAGIC
# MAGIC Find out what broke, when and why, and prove it. Each checkpoint says how long it takes.
# MAGIC
# MAGIC ## What you have
# MAGIC
# MAGIC Your evidence is in six tables in the catalog `tansyfold_walls`. They hold eight weeks of orders, from Wednesday 7 January 2026 to Thursday 5 March 2026, 09:00. All times are UTC.
# MAGIC
# MAGIC | Table | One row is | What it holds |
# MAGIC |---|---|---|
# MAGIC | `bronze.orders_raw` | one order, as the shop sent it | paid orders and free samples, by `channel` (`web`, `app`, `phone`). `order_ts` is when the customer placed the order, `ingested_at` when it was loaded |
# MAGIC | `silver.orders` | one paid order | the orders that count as revenue |
# MAGIC | `gold.daily_revenue` | one day | revenue, orders and average order value, as the dashboard shows them |
# MAGIC | `silver.stock_levels` | one wallpaper in one warehouse | units on hand and the shelf |
# MAGIC | `ops.pipeline_runs` | one run of one job | `source` and `target` table, start, end, `status`, `error_message`. `rows_processed` is the row count the job reported |
# MAGIC | `ops.table_history` | one change to one table | the saved Delta history of the `bronze`, `silver` and `gold` tables. The platform team saves it here, because Delta keeps it for 30 days by default. `DESCRIBE HISTORY` on the lab's tables shows only your setup run |
# MAGIC
# MAGIC ## How it works
# MAGIC
# MAGIC You solve the case in five checkpoints that all work the same way:
# MAGIC
# MAGIC 1. Read the question.
# MAGIC 2. Write your queries in the empty cells under it. Add cells when you need more.
# MAGIC 3. Fill in the answers and run the check. It tells you which are right.
# MAGIC
# MAGIC Run the cells one by one, not with **Run all**: the hints are cells too.
# MAGIC
# MAGIC `show_sql` runs a query and shows the result. `%sql` and PySpark work too.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %md
# MAGIC First tell Maren, out loud or on paper, that you are looking into it and when she hears more.

# COMMAND ----------

# MAGIC %md
# MAGIC **How to read `ops.table_history`.** `operation` is the kind of change. `operationParameters` says what it was told to do, `operationMetrics` how many rows it touched.
# MAGIC
# MAGIC To take one value out of the last two, put its name in square brackets, as below. Names differ by operation, so look at the whole column first.

# COMMAND ----------

show_sql("""
SELECT `timestamp`, operation,
       operationParameters['mode'] AS mode,
       operationMetrics['numOutputRows'] AS rows_written
FROM ops.table_history
WHERE table_name = 'bronze.orders_raw' AND operation = 'WRITE'
ORDER BY `timestamp` DESC
LIMIT 5
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Checkpoint 1: how big is the drop?
# MAGIC **About 8 minutes**
# MAGIC
# MAGIC Start with the number Maren sees. Which is the first full day that is clearly too low, and how much revenue does that weekday usually bring in?
# MAGIC
# MAGIC For the usual revenue, take the average of the same weekday in the four weeks before.
# MAGIC
# MAGIC The first query is started for you: fill in the table the dashboard reads. The second one is yours.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""
SELECT order_date, date_format(order_date, 'EEEE') AS weekday, revenue, orders, avg_order_value
FROM __________
ORDER BY order_date DESC
""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your answers

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your answers

# How much revenue does the weekday of the first bad day usually bring in? Take the average of the four weeks before, in whole pounds.
usual_revenue = ""

# How many orders does the dashboard count on that first bad day?
orders_that_day = ""

# COMMAND ----------

check("1")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for five minutes?
# MAGIC Run the first hint, try again, then run the second. Still stuck after both? Open part 1 of `99_Solution`, only that part.

# COMMAND ----------

hint("1", 1)

# COMMAND ----------

hint("1", 2)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Checkpoint 2: where does it come from?
# MAGIC **About 15 minutes**
# MAGIC
# MAGIC So orders are missing. What do they have in common, and which tables still have them?
# MAGIC
# MAGIC Start at the dashboard's table and go back one table at a time. New table? Look at ten rows first.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your answers

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your answers

# What do the missing orders have in common? Nothing checks this one.
missing_kind = ""

# How many paid orders of that kind were placed on the same weekday one week earlier?
week_before = ""

# Go back to the first table the orders land in. How many orders of that kind does it hold for the first bad day, free samples included? 0 is possible.
still_found = ""

# COMMAND ----------

check("2")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for ten minutes?
# MAGIC Run the two hints, one at a time. Still stuck? Open part 2 of `99_Solution`, only that part.

# COMMAND ----------

hint("2", 1)

# COMMAND ----------

hint("2", 2)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Write to Maren
# MAGIC **About 5 minutes**
# MAGIC
# MAGIC Maren presents at 10:00, so she needs a message before you know the cause. Fill in the four short lines below.
# MAGIC
# MAGIC Say which days you have checked all the way from the shop to the dashboard, and do not vouch for the others yet. Leave out table names, and do not guess at the cause. Nothing checks this one. Part 2 of `99_Solution` ends with a message to compare yours with.

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your message

message = """
What we know:
What we do not know yet:
What to do with the number at 10:00:
When you hear more:
"""
print(message)

# COMMAND ----------

# MAGIC %md
# MAGIC **This is a good place for a break.** To go on later, run the cell with `%run ./variables` at the top of this notebook and start at checkpoint 3a. The tables stay as they are.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Checkpoint 3a: what changed, and when?
# MAGIC **About 20 minutes**
# MAGIC
# MAGIC You know which orders are missing. Now find out what is different about them, and what happened just before the first one.
# MAGIC
# MAGIC ### Step 1: find the difference
# MAGIC Put a few missing orders next to orders that did arrive, and look for the difference. Then find the first paid order that is missing.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: read what happened before
# MAGIC Next, find out what happened to the tables just before the first missing order was placed. One of your six tables keeps that record. Look for operations that do not run every hour.
# MAGIC
# MAGIC Do not stop at the first one you find. For each one, ask which orders it would have hit if it did the harm. Then check whether those orders are missing.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your answers

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your answers

# When was the first missing paid order placed? Write it as YYYY-MM-DD HH:MM.
first_missing_at = ""

# When was the change made that started the loss? Take the `timestamp` of its row in the history. Same format.
changed_at = ""

# COMMAND ----------

check("3a")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for ten minutes?
# MAGIC Run the two hints, one at a time. Still stuck? Open part 3a of `99_Solution`, only that part.

# COMMAND ----------

hint("3a", 1)

# COMMAND ----------

hint("3a", 2)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Checkpoint 3b: why did the load not fail?
# MAGIC **About 15 minutes**
# MAGIC
# MAGIC The runs that lost the orders are green. Another run that night is red. Put them next to each other and find out:
# MAGIC
# MAGIC - What did the green runs report, and what did they really do?
# MAGIC - Why did they leave these orders out?
# MAGIC - Did the red run matter? Ask first which jobs read the table it writes.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your answers

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your answers

# Find the first load that left paid orders out. How many orders did it read?
rows_read = ""

# How many of them did it insert?
rows_inserted = ""

# The failed job was run again. How many of the missing paid orders were placed after that second run ended, up to Thursday 09:00? Leave the free samples out. 0 is possible.
lost_after_recovery = ""

# One line: which rule left the orders out, and why do the lost orders fail it? The check only sees whether you wrote one.
why_left_out = ""

# COMMAND ----------

check("3b")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for ten minutes?
# MAGIC Run the two hints, one at a time. Still stuck? Open part 3b of `99_Solution`, only that part.

# COMMAND ----------

hint("3b", 1)

# COMMAND ----------

hint("3b", 2)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Checkpoint 4: does your cause explain all of it?
# MAGIC **About 15 minutes**
# MAGIC
# MAGIC You have a cause. Now test it against the numbers, in two steps.
# MAGIC
# MAGIC ### Step 1: count both groups on both days
# MAGIC Compare the paid orders customers placed with the paid orders that reached `silver.orders`. Count two groups: the one your cause should hit, and everybody else. Do that for the bad day and for a good day, the same weekday one week earlier.
# MAGIC
# MAGIC One query can fill this table:
# MAGIC
# MAGIC | Day | Group | Paid orders placed | Paid orders in `silver.orders` |
# MAGIC |---|---|---|---|
# MAGIC | good day | the group your cause should hit | ? | ? |
# MAGIC | good day | everybody else | ? | ? |
# MAGIC | bad day | the group your cause should hit | ? | ? |
# MAGIC | bad day | everybody else | ? | ? |

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: how much of the drop does that explain?
# MAGIC Add the value of the lost orders to the bad day's revenue on the dashboard. Compare the sum with `usual_revenue` from checkpoint 1. What does your cause not explain?

# COMMAND ----------

# ✏️ STUDENT EXERCISE

show_sql("""

""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your answers

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your answers

# Take the group your cause should hit. How many paid orders were placed in it on the bad day?
placed_by_group = ""

# How many paid orders did everybody else place on the good day?
others_good_day = ""

# One line: what does your cause not explain? The check only sees whether you wrote one.
not_explained = ""

# COMMAND ----------

check("4")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for ten minutes?
# MAGIC Run the two hints, one at a time. Still stuck? Open part 4 of `99_Solution`, only that part.

# COMMAND ----------

hint("4", 1)

# COMMAND ----------

hint("4", 2)
