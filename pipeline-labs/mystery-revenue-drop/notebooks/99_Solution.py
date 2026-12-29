# Databricks notebook source
# MAGIC %md
# MAGIC # The whole investigation
# MAGIC Open only the part you need. Parts 1 to 4 belong to the checkpoints of `01_Investigation`, parts 5 and 6 to `02_Incident_Report`.
# MAGIC
# MAGIC Every cell is commented out. To run one, select everything below its first line and press `Ctrl+/` (`Cmd+/` on a Mac).

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 1: how big is the drop?

# COMMAND ----------

# ✅ SOLUTION: checkpoint 1, how big is the drop?

# # Start with the number Maren looks at, on the table the dashboard reads.
# show_sql("""
# SELECT order_date, date_format(order_date, 'EEEE') AS weekday, revenue, orders, avg_order_value
# FROM gold.daily_revenue
# ORDER BY order_date DESC
# """)
#
# # The top row, Thursday 5 March, holds only nine hours. It is not a full day, so it says nothing yet.
# # Wednesday 4 March is the first full day that is clearly too low: £77,715.10.
# # Tuesday looks fine: £128,879.80, a usual Tuesday.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 1, a fair number to compare with

# # A Sunday brings in over 20% more than a Tuesday, so compare a Wednesday with Wednesdays.
# wednesdays = spark.sql("""
# SELECT avg(revenue) AS revenue, avg(orders) AS orders, sum(revenue) / sum(orders) AS avg_order_value
# FROM gold.daily_revenue
# WHERE order_date IN ('2026-02-04', '2026-02-11', '2026-02-18', '2026-02-25')
# """).first()
# bad_day = spark.sql("SELECT * FROM gold.daily_revenue WHERE order_date = '2026-03-04'").first()
#
# print(f"Usual Wednesday, revenue in £: {wednesdays.revenue:,.2f} (expect 129,729.01)")
# print(f"4 March, revenue in £: {bad_day.revenue:,.2f} (expect 77,715.10)")
# print(f"Change in %: {100 * (bad_day.revenue / wednesdays.revenue - 1):.1f} (expect -40.1)")
# print(f"Usual Wednesday, orders: {wednesdays.orders:.0f} (expect 982)")
# print(f"4 March, orders: {bad_day.orders} (expect 598)")
# print(f"Usual Wednesday, average order in £: {wednesdays.avg_order_value:.2f} (expect 132.11)")
# print(f"4 March, average order in £: {bad_day.avg_order_value} (expect 129.96)")
#
# usual_revenue = wednesdays.revenue
# orders_that_day = bad_day.orders
# check("1")
#
# # What it means: far fewer orders, each worth about the usual amount. The prices are fine, rows are missing.
# # Next question: which orders are missing, and where did they get lost?

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 2: where does it come from?

# COMMAND ----------

# ✅ SOLUTION: checkpoint 2, which table feeds which

# # A job builds the dashboard table. The list of runs says which table it reads. Follow that back, job by job, to the shop.
# show_sql("""
# SELECT DISTINCT job_name, source, target
# FROM ops.pipeline_runs
# ORDER BY job_name
# """)
#
# # checkout -> bronze.orders_raw -> silver.orders -> gold.daily_revenue.
# # sync_stock stands apart: no job reads the table it writes.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 2, one step back

# # One step back from the dashboard is silver.orders. Split a good and a bad Wednesday in the same way.
# # If you split by hour, a bit is missing nearly everywhere. If you split by channel, all of it is in one place.
# show_sql("""
# SELECT channel,
#        count_if(date(order_ts) = '2026-02-25') AS week_before,
#        count_if(date(order_ts) = '2026-03-04') AS wednesday
# FROM silver.orders
# GROUP BY channel
# ORDER BY channel
# """)
#
# # app 377 and 0, phone 106 and 102, web 520 and 496.
# # So the 40% drop is one channel at zero. Split a drop by its groups before you look for a reason.
# # Either nobody bought in the app on Wednesday, or the orders got lost on the way. The table before this one can tell.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 2, two steps back

# # The same day in the raw table.
# show_sql("""
# SELECT channel, count(*) AS orders
# FROM bronze.orders_raw
# WHERE date(order_ts) = '2026-03-04'
# GROUP BY channel
# ORDER BY channel
# """)
#
# week_before = spark.sql("SELECT count(*) FROM silver.orders WHERE channel = 'app' AND date(order_ts) = '2026-02-25'").first()[0]
# still_found = spark.sql("SELECT count(*) FROM bronze.orders_raw WHERE channel = 'app' AND date(order_ts) = '2026-03-04'").first()[0]
# print(f"App orders a week before, in silver.orders: {week_before} (expect 377)")
# print(f"App orders on 4 March, in bronze.orders_raw: {still_found} (expect 437)")
# missing_kind = "All of them were placed in the app."
# check("2")
#
# # The app sold as usual: 437 orders, free samples included. None of them is in silver.orders.
# # So they get lost between these two tables, and nowhere else.
# # If they were missing from the raw table too, you would ask the app team next:
# # how many orders does the checkout have for that day?

# COMMAND ----------

# ✅ SOLUTION: the message to Maren

# message = """
# We know that customers ordered in the app on Wednesday as usual, and that none of these orders is counted on the dashboard.
# We do not know the cause yet, or whether Tuesday is affected too.
# Please do not present Wednesday's or today's revenue as final. If somebody asks: orders came in, but the dashboard is missing some of them.
# You will hear from me at 10:30, with the cause or with what is still open.
# """
# print(message)
#
# # It answers her question, tells her what to do at 10:00, and promises a time instead of a cause.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 3a: what changed, and when?

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3a, what is different about them

# # Which app orders are in the raw table but not in silver.orders? Start on Tuesday, before the trouble.
# show_sql("""
# SELECT r.*
# FROM bronze.orders_raw r
# LEFT ANTI JOIN silver.orders o ON r.order_id = o.order_id
# WHERE r.channel = 'app' AND r.order_ts >= '2026-03-03'
# ORDER BY r.order_ts
# """)
#
# # 550 rows. The first 58 are free samples with a total of 0.00. They were never meant to arrive.
# # From 22:44:19 on every app order is in the list, paid or not. In all of them order_total is empty,
# # and the amount is in total_amount.
#
# # Without the date and the channel, the same join returns 11,146 orders from eight weeks. 10,722 of them are free samples.
# # So most rows that are missing here are supposed to be missing. Compare a gap with its normal size before you call it evidence.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3a, one lost order next to one that arrived

# show_sql("""
# SELECT order_id, order_ts, channel, rolls, order_total, total_amount
# FROM bronze.orders_raw
# WHERE channel = 'app' AND order_ts BETWEEN '2026-03-03 22:30' AND '2026-03-03 22:50'
# ORDER BY order_ts
# """)
#
# # Same channel, a few minutes apart, and the amount moved to another column.
# # So something changed on Tuesday shortly before 22:44. The table history says who changed what.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3a, what happened just before

# show_sql("""
# SELECT `timestamp`, table_name, userName, operation, operationParameters, operationMetrics
# FROM ops.table_history
# WHERE `timestamp` BETWEEN '2026-03-03 22:00' AND '2026-03-04 00:00'
# ORDER BY `timestamp`
# """)
#
# first_missing_at = spark.sql("""
# SELECT date_format(min(r.order_ts), 'yyyy-MM-dd HH:mm:ss')
# FROM bronze.orders_raw r
# LEFT ANTI JOIN silver.orders o ON r.order_id = o.order_id
# WHERE coalesce(r.order_total, r.total_amount) > 0
# """).first()[0]
# changed_at = spark.sql("""
# SELECT date_format(`timestamp`, 'yyyy-MM-dd HH:mm:ss')
# FROM ops.table_history
# WHERE operation = 'ADD COLUMNS' AND contains(operationParameters['columns'], 'total_amount')
# """).first()[0]
# print("First paid order that is missing:", first_missing_at)
# print("Column added:", changed_at)
# check("3a")
#
# # The history has nine rows for these two hours. Seven are ordinary writes and merges. The other two each add a column to the raw table:
# # 22:12:26, svc-web-release adds gift_note. 22:38:12, svc-app-release adds total_amount.
# # total_amount is the column that has the amount of the lost orders. The first one follows six minutes later: TF170025, £56.95.
# # The app's release did more than add a column. It came with a rename: the app stopped filling order_total and fills total_amount instead.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3a, clear the other change

# # If gift_note did harm, orders would be missing after 22:12:26. Count the paid ones placed and arrived since then.
# show_sql("""
# SELECT r.channel, count(*) AS placed, count(o.order_id) AS arrived
# FROM bronze.orders_raw r
# LEFT JOIN silver.orders o ON r.order_id = o.order_id
# WHERE coalesce(r.order_total, r.total_amount) > 0 AND r.order_ts > '2026-03-03 22:12:26'
# GROUP BY r.channel
# ORDER BY r.channel
# """)
#
# web_arrived = spark.sql("""
# SELECT count(*)
# FROM silver.orders
# WHERE channel = 'web' AND order_ts > '2026-03-03 22:12:26'
# """).first()[0]
# print(f"Paid web orders placed after 22:12:26 that arrived: {web_arrived} (expect 581)")
#
# # app 428 placed and 4 arrived, phone 118 and 118, web 581 and 581.
# # Every paid web order arrived, the 24 with a gift note too. The 4 app orders that arrived were placed between the two changes.
# # So adding gift_note broke nothing. When two changes are this close together, ask which orders each one would have hit.
# # Then check whether those orders are missing.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 3b: why did the load not fail?

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3b, what the runs reported

# # The runs of that night, green and red.
# show_sql("""
# SELECT job_name, source, target, started_at, ended_at, status, rows_processed, error_message
# FROM ops.pipeline_runs
# WHERE started_at BETWEEN '2026-03-03 22:00' AND '2026-03-04 00:00'
# ORDER BY started_at
# """)
#
# # load_orders ran from 23:04 to 23:05. It is green and reports 51 rows. That looks like a load that worked.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3b, what the runs did

# # What did the same loads do to the table? The history has the rows read, the rows inserted and the rule.
# show_sql("""
# SELECT `timestamp`,
#        operationMetrics['numSourceRows'] AS rows_read,
#        operationMetrics['numTargetRowsInserted'] AS rows_inserted,
#        operationParameters['notMatchedPredicates'] AS insert_rule
# FROM ops.table_history
# WHERE operation = 'MERGE' AND `timestamp` BETWEEN '2026-03-03 21:00' AND '2026-03-04 02:00'
# ORDER BY `timestamp`
# """)
#
# first_load = spark.sql("""
# SELECT operationMetrics['numSourceRows'] AS rows_read, operationMetrics['numTargetRowsInserted'] AS rows_inserted
# FROM ops.table_history
# WHERE operation = 'MERGE' AND `timestamp` = '2026-03-03 23:05:00'
# """).first()
# rows_read, rows_inserted = first_load.rows_read, first_load.rows_inserted
# print(f"Read by the load at 23:05: {rows_read} (expect 51)")
# print(f"Inserted by it: {rows_inserted} (expect 36)")
#
# # An order is inserted when s.order_total > 0. The rule is there for a good reason: free samples are not revenue.
# # Now read it with the values of the first lost order: NULL > 0. That is not true, so the row is left out.
# # Nothing is wrong with the statement, so nothing fails. The rule is the same before and after 22:38, only the rows changed.
# # SUCCEEDED says that no error was raised. rows_processed counts what the job read. Neither says that the rows arrived.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 3b, the failed job

# # sync_stock failed at 22:52, eight minutes after the first lost order. Right night, a real error. Is it the cause?
# # Ask first which jobs read the table it writes.
# show_sql("""
# SELECT DISTINCT job_name, source, target
# FROM ops.pipeline_runs
# WHERE 'silver.stock_levels' IN (source, target)
# """)
#
# # One row, and it is sync_stock itself. No job reads the table, so nothing on the way to revenue touches it. That clears the job.
# # Then check whether orders were still lost after it worked again at 23:27.
# lost_after_recovery = spark.sql("""
# SELECT count(*)
# FROM bronze.orders_raw r
# LEFT ANTI JOIN silver.orders o ON r.order_id = o.order_id
# WHERE coalesce(r.order_total, r.total_amount) > 0 AND r.order_ts > '2026-03-03 23:27:00'
# """).first()[0]
# print(f"Paid orders placed after 23:27 and lost: {lost_after_recovery} (expect 417)")
# why_left_out = "The load inserts an order only when order_total > 0. The lost orders have no order_total, and NULL > 0 is not true."
# check("3b")
#
# # 417 more paid orders were lost after that. This alone does not clear sync_stock:
# # a failed job can leave damage behind that is still there after a good run.
# # The first lost order was placed 41 seconds before the failed run started. That does not clear the job either:
# # load_orders only got to that order at 23:05, after the failure. Two times close together prove nothing, whichever came first.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 4: does your cause explain all of it?

# COMMAND ----------

# ✅ SOLUTION: checkpoint 4, the proof

# # If the cause is right, it hits every paid app order after the change and nobody else.
# # A paid order is one with a total above 0 in whichever column has it.
# show_sql("""
# SELECT date(r.order_ts) AS day,
#        r.channel = 'app' AS should_be_hit,
#        count(*) AS placed,
#        count(o.order_id) AS arrived,
#        sum(CASE WHEN o.order_id IS NULL THEN coalesce(r.order_total, r.total_amount) ELSE 0 END) AS not_arrived
# FROM bronze.orders_raw r
# LEFT JOIN silver.orders o ON r.order_id = o.order_id
# WHERE coalesce(r.order_total, r.total_amount) > 0
#   AND date(r.order_ts) IN ('2026-02-25', '2026-03-04')
# GROUP BY 1, 2
# ORDER BY 1, 2
# """)
#
# placed_by_group = spark.sql("""
# SELECT count(*)
# FROM bronze.orders_raw
# WHERE channel = 'app' AND date(order_ts) = '2026-03-04' AND coalesce(order_total, total_amount) > 0
# """).first()[0]
# others_good_day = spark.sql("""
# SELECT count(*)
# FROM bronze.orders_raw
# WHERE channel <> 'app' AND date(order_ts) = '2026-02-25' AND coalesce(order_total, total_amount) > 0
# """).first()[0]
# print(f"Paid app orders placed on 4 March: {placed_by_group} (expect 382)")
# print(f"Paid orders everybody else placed on 25 February: {others_good_day} (expect 626)")
#
# # Good day, 25 February: app 377 placed and 377 arrived, everybody else 626 and 626.
# # Bad day, 4 March: app 382 placed and 0 arrived, everybody else 598 and 598.
# # The cause accounts for every missing order of Wednesday: 382 orders, £48,669.70.

# COMMAND ----------

# ✅ SOLUTION: checkpoint 4, what is left over

# # £77,715.10 on the dashboard and £48,669.70 lost make £126,384.80. A usual Wednesday is £129,729.01.
# not_explained = "£3,344.21 of the gap: 980 orders where about 982 are usual, each worth about £3 less than usual."
# print(not_explained)
# check("4")
#
# # That is not the incident. The day had almost the usual number of orders, worth £128.96 each instead of £132.11.
# # Put it in the report, so nobody finds it later and doubts the rest.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 5: repair a copy

# COMMAND ----------

# ✅ SOLUTION: the repair

# # The total is needed twice: in the rule that decides, and in the value that is inserted.
# # Work it out once in the source query, so both use the same one.
# show_sql("""
# CREATE OR REPLACE TABLE tansyfold_walls.repair.orders AS
# SELECT * FROM tansyfold_walls.silver.orders
# """)
#
# show_sql("""
# MERGE INTO tansyfold_walls.repair.orders t
# USING (
#   SELECT order_id, order_ts, channel, customer_id, coalesce(order_total, total_amount) AS order_total
#   FROM tansyfold_walls.bronze.orders_raw
# ) s
# ON t.order_id = s.order_id
# WHEN NOT MATCHED AND s.order_total > 0 THEN
#   INSERT *
# """)
#
# check_repair()
#
# # INSERT * takes the value for each column from the source column with the same name.
# # With coalesce only in the rule, 424 rows go in, but their total is still empty. Wednesday stays at £77,715.10.
# # Check a repair by the number that was wrong, not by the rows it wrote.
# # At work, merge only the app orders since the change.
# # Take each order_id once, because an order that is in the raw table twice is inserted twice.

# COMMAND ----------

# ✅ SOLUTION: the repair, before and after

# show_sql("""
# SELECT 'on the dashboard' AS wednesday_4_march, orders, revenue
# FROM gold.daily_revenue
# WHERE order_date = '2026-03-04'
# UNION ALL
# SELECT 'after the repair', count(*), sum(order_total)
# FROM repair.orders
# WHERE date(order_ts) = '2026-03-04'
# """)
#
# repaired = spark.sql("""
# SELECT count(*) AS all_rows, sum(CASE WHEN date(order_ts) = '2026-03-04' THEN order_total END) AS wednesday
# FROM repair.orders
# """).first()
# print(f"Rows in repair.orders: {repaired.all_rows:,} (expect 60,610)")
# print(f"Wednesday 4 March in £: {repaired.wednesday:,.2f} (expect 126,384.80)")

# COMMAND ----------

# ✅ SOLUTION: the second message to Maren

# message = """
# The right number for Wednesday is £126,384.80, not the £77,715.10 that the dashboard still shows.
# The drop is not real: customers ordered as usual, and the dashboard missed the app's orders.
# Tuesday is affected too, but only by £1,334.85. Today's number is still too low, because the app's orders are still missing from it.
# """
# print(message)
#
# # Wednesday is still 2.6% under a usual one. If she asks: about as many orders as always, each worth a little less.

# COMMAND ----------

# ✅ SOLUTION: the query for work, on a real history

# # The same query on the table you just built. Only the source in the FROM line is different.
# # Each run of the repair adds 71,332 rows read and 424 rows written to today's numbers.
# show_sql("""
# SELECT date(`timestamp`) AS day,
#        sum(CAST(operationMetrics['numSourceRows'] AS BIGINT)) AS rows_read,
#        sum(CAST(operationMetrics['numTargetRowsInserted'] AS BIGINT) + CAST(operationMetrics['numTargetRowsUpdated'] AS BIGINT)) AS rows_written,
#        round(100 * sum(CAST(operationMetrics['numTargetRowsInserted'] AS BIGINT) + CAST(operationMetrics['numTargetRowsUpdated'] AS BIGINT))
#              / nullif(sum(CAST(operationMetrics['numSourceRows'] AS BIGINT)), 0)) AS pct_written
# FROM (DESCRIBE HISTORY tansyfold_walls.repair.orders)
# WHERE operation = 'MERGE'
# GROUP BY 1 ORDER BY 1 DESC
# """)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Part 6: the report

# COMMAND ----------

# ✅ SOLUTION: the numbers for the impact

# # Everything that is missing until Thursday 09:00, day by day.
# show_sql("""
# SELECT date(r.order_ts) AS day, count(*) AS orders, sum(r.total_amount) AS amount
# FROM bronze.orders_raw r
# LEFT ANTI JOIN silver.orders o ON r.order_id = o.order_id
# WHERE coalesce(r.order_total, r.total_amount) > 0
# GROUP BY 1
# ORDER BY 1
# """)
#
# # 3 March: 9 orders, £1,334.85. 4 March: 382 orders, £48,669.70. 5 March until 09:00: 33 orders, £5,355.50.

# COMMAND ----------

# ✅ SOLUTION: the finished report

# timeline = """
# Tuesday 3 March, 22:38:12: the app release adds the column total_amount to bronze.orders_raw.
# 22:44:19: the first lost order, TF170025. 23:05: the first load that leaves app orders out, 51 read and 36 inserted.
# Thursday 5 March, 09:15: Maren reports the drop.
# """
#
# impact = """
# The drop is not real. Customers ordered as usual, but the dashboard missed the app orders.
# Missing until Thursday 09:00: 424 paid orders worth £55,360.05, 382 of them (£48,669.70) on Wednesday. No sale was lost, only the count of it.
# Wednesday was £126,384.80, not £77,715.10.
# """
#
# cause = """
# The release of the app's checkout renamed order_total to total_amount, so order_total has been empty for app orders since then.
# load_orders inserts an order only when order_total > 0. That is never true for an empty value, so it left every app order out and reported success.
# """
#
# evidence = """
# 25 February: 377 of 377 paid app orders arrived, and 626 of 626 others. 4 March: 0 of 382 paid app orders arrived, and 598 of 598 others.
# No paid order is unaccounted for. £3,344.21 of the gap to a usual Wednesday is not the incident: 980 orders where about 982 are usual, each worth about £3 less.
# """
#
# fix = """
# Change the load, so it takes coalesce(order_total, total_amount). That works today and does not wait for a release.
# Until then the load loses app orders every hour. The same expression brings the lost orders back, and the raw table has all of them.
# """
#
# prevention = """
# The app team tells us before a field changes. In case they forget, the load stops when orders come without a total, instead of treating them like free samples. Web and phone orders then wait too, but a late number is better than a wrong one.
# That check would have fired on Tuesday at 23:05, before Wednesday had even started. Revenue per channel on the dashboard would have shown it on Wednesday morning.
# """
#
# ruled_out = """
# sync_stock failed on Tuesday at 22:52. It writes silver.stock_levels, which no job on the way to revenue reads.
# It worked again at 23:27, and 417 more paid orders were lost after that.
# The web release added gift_note to bronze.orders_raw at 22:12. All 581 paid web orders placed after it arrived.
# """
#
# print_report()
#
# # You can defend the other fix too: ask the app team to put the old name back.
# # It is cleaner, because nobody agreed on the new name. But it needs another release, and you still have to merge in the lost orders.
# # At work, read the merge itself first when you can open it. Here the history had to tell you the rule.
