# Databricks notebook source
# MAGIC %md
# MAGIC # Repair and report
# MAGIC You know what broke, when and why. Now give Maren the right number, and write down what happened. About 50 minutes.
# MAGIC
# MAGIC Start here when checkpoint 4 of `01_Investigation` says that the cause is proven.

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1. Repair a copy
# MAGIC **About 15 minutes**
# MAGIC
# MAGIC First the number. To get it, build the table `tansyfold_walls.repair.orders`:
# MAGIC
# MAGIC - It has the same columns as `silver.orders`.
# MAGIC - It holds every order that is in `silver.orders` today, plus the paid orders that got lost.
# MAGIC - Free samples stay out of it.
# MAGIC
# MAGIC Start from a copy of `silver.orders`, then bring the lost orders in with one `MERGE`. Your cell should give the same table when you run it twice.
# MAGIC
# MAGIC Fill in the blanks. Your query inside `USING` has to return the same columns as `silver.orders`. The blank after `WHEN NOT MATCHED` is for a condition. Delete that blank only if your query already leaves out the free samples.

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# First the copy.
show_sql("""
CREATE OR REPLACE TABLE tansyfold_walls.repair.orders AS
__________
""")

# Then the lost orders.
show_sql("""
MERGE INTO tansyfold_walls.repair.orders t
USING (
  __________
) s
ON __________
WHEN NOT MATCHED __________ THEN
  INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check your repair
# MAGIC The check reads three numbers from your table: its rows, the rows without a total, and the revenue on Wednesday.

# COMMAND ----------

check_repair()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stuck for ten minutes?
# MAGIC Run the two hints, one at a time. Still stuck? Open part 5 of `99_Solution`, only that part.

# COMMAND ----------

hint("repair", 1)

# COMMAND ----------

hint("repair", 2)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2. Wednesday before and after your repair
# MAGIC Now see what your repair does to Maren's number. The first row is what the dashboard shows for 4 March. The second is the same day from your repaired table.

# COMMAND ----------

if spark.catalog.tableExists(REPAIR_ORDERS):
    display(spark.sql(f"""
        SELECT 'on the dashboard' AS wednesday_4_march, orders, revenue, avg_order_value
        FROM {DAILY_REVENUE}
        WHERE order_date = '2026-03-04'
        UNION ALL
        SELECT 'after your repair', count(*), sum(order_total), CAST(avg(order_total) AS DECIMAL(10,2))
        FROM {REPAIR_ORDERS}
        WHERE date(order_ts) = '2026-03-04'
    """))
else:
    print("Build repair.orders first.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tell Maren
# MAGIC She is waiting for the number. Write her three short lines. Nothing checks this one. Part 5 of `99_Solution` has a message to compare yours with.

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your second message

message = """
The right number for Wednesday:
Is the drop real?
Are Tuesday and today affected too?
"""
print(message)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3. How you would fix it at work
# MAGIC Here you repaired a copy, so you could compare before and after. At work the load goes on losing orders every hour until somebody stops it. There are two ways:
# MAGIC
# MAGIC | | Change the load | Ask the app team to put the old column name back |
# MAGIC |---|---|---|
# MAGIC | What changes | the load takes the total from whichever column has it | the app fills `order_total` again |
# MAGIC | When the loss stops | with the next run after your change, today | when the app team has made another release |
# MAGIC | What speaks against it | the load now depends on a name nobody agreed on | the load keeps losing orders until then, and you wait for somebody else |
# MAGIC
# MAGIC Whichever you choose, the lost orders still have to be brought back. Work in this order:
# MAGIC
# MAGIC 1. Stop the loss. Tell the app team what their release did, before they change it again.
# MAGIC 2. Bring the lost orders back: only the app's, only since the release, and each `order_id` once.
# MAGIC 3. Let the revenue table rebuild.
# MAGIC 4. Check that the dashboard now shows the right number for Wednesday.
# MAGIC 5. Tell everybody else who reads `silver.orders`.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4. The report
# MAGIC **About 15 minutes**
# MAGIC
# MAGIC You have the right number, so write down what happened. Fill in the seven fields with a few short sentences each. Write for somebody who was not there.
# MAGIC
# MAGIC | Field | What belongs in it |
# MAGIC |---|---|
# MAGIC | `timeline` | the times that matter, from the change to Maren's message |
# MAGIC | `impact` | the answer to Maren's question: is the drop real? How many orders and how much money are missing from the dashboard until Thursday 09:00, and was a sale lost? |
# MAGIC | `cause` | what changed, the rule that decides what the load inserts, and why the lost orders fail it |
# MAGIC | `evidence` | the numbers you put in the table of checkpoint 4, and the part of the drop your cause does not explain |
# MAGIC | `fix` | which of the two ways in section 3 you choose, and why |
# MAGIC | `prevention` | what stops this the next time, even when nobody tells you about the change |
# MAGIC | `ruled_out` | what looked guilty, and what clears it |

# COMMAND ----------

# ✏️ STUDENT EXERCISE

# A query for the numbers in impact. In total, it has to find as many orders as your repair added to the copy.
show_sql("""

""")

# COMMAND ----------

# ✏️ STUDENT EXERCISE: your report

timeline = """

"""

impact = """

"""

cause = """

"""

evidence = """

"""

fix = """

"""

prevention = """

"""

ruled_out = """

"""

# COMMAND ----------

print_report()

# COMMAND ----------

# MAGIC %md
# MAGIC Part 6 of `99_Solution` has a finished report to compare yours with.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5. One query for work
# MAGIC The case is closed, and this query is yours to keep. For each day it shows how many rows a load read and how many it wrote. It takes both from the `MERGE` rows in the table's history. Here it runs on the saved history of `silver.orders`.
# MAGIC
# MAGIC At work, replace the `FROM` line with the one in the comment, and put in your own table.

# COMMAND ----------

show_sql("""
SELECT date(`timestamp`) AS day,
       sum(CAST(operationMetrics['numSourceRows'] AS BIGINT)) AS rows_read,
       sum(CAST(operationMetrics['numTargetRowsInserted'] AS BIGINT) + CAST(operationMetrics['numTargetRowsUpdated'] AS BIGINT)) AS rows_written,
       round(100 * sum(CAST(operationMetrics['numTargetRowsInserted'] AS BIGINT) + CAST(operationMetrics['numTargetRowsUpdated'] AS BIGINT))
             / nullif(sum(CAST(operationMetrics['numSourceRows'] AS BIGINT)), 0)) AS pct_written
FROM (SELECT * FROM ops.table_history WHERE table_name = 'silver.orders')
-- at work: FROM (DESCRIBE HISTORY my_catalog.my_schema.my_table)
WHERE operation = 'MERGE'
GROUP BY 1 ORDER BY 1 DESC
""")

# COMMAND ----------

# MAGIC %md
# MAGIC The loads that ran on 4 March read 1,145 rows and wrote 596 of them, which is 52%. On an ordinary full day here the loads write about 85%. The dashboard shows 598 orders for 4 March, because it goes by when the customer ordered, not by when the load ran.
# MAGIC
# MAGIC How to read it on your own table:
# MAGIC
# MAGIC - Compare a day with your table's usual days. A low percentage alone does not mean something is broken.
# MAGIC - The query cannot see rows that were filtered out before the merge.
# MAGIC
# MAGIC The two `ops` tables belong to this lab. At work, look here instead:
# MAGIC
# MAGIC - **The rule itself:** the code of the load. When you can open it, read it first.
# MAGIC - **Runs and their status:** the run list of the job, or the system tables for jobs. For row counts, use the table's history.
# MAGIC - **Changes to a table:** `DESCRIBE HISTORY`, 30 days back by default.

# COMMAND ----------

# MAGIC %md
# MAGIC **That is the end of the lab.** Maren asked whether the drop is real, and you can answer her and prove it.
# MAGIC
# MAGIC When you are done with the tables, `DROP CATALOG tansyfold_walls CASCADE` removes everything the lab made, your repair included.
