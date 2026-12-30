# Databricks notebook source
# MAGIC %md
# MAGIC # The model review
# MAGIC **Finish your own review in `02_Review_Template` first.** Everything below gives answers away.
# MAGIC
# MAGIC This is the review a senior engineer would post. Take about 25 minutes: compare it with yours, then score yours at the end.
# MAGIC
# MAGIC The code cells hold the queries behind the numbers, commented out. If your number differs, run the query:
# MAGIC
# MAGIC 1. Select every line below the title of the cell.
# MAGIC 2. Press `Ctrl` + `/` (`Cmd` + `/` on a Mac) to remove the `#` signs.
# MAGIC 3. Run the cell. The queries only read, so they change nothing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## The decision: request changes
# MAGIC The total is right. The pull request still can't go in, because the merge starts the nightly job. Six findings block it:
# MAGIC
# MAGIC 1. Everybody in the company can read bronze, with every email address. Critical.
# MAGIC 2. Email addresses reach silver inside the URL. Critical.
# MAGIC 3. Purchases from app 5.0 vanish. Critical.
# MAGIC 4. Repeats are only removed within one batch. Critical.
# MAGIC 5. The summary can fail while the job stays green. High.
# MAGIC 6. Rows are left out and nobody can see how many. High.
# MAGIC
# MAGIC Two become tickets:
# MAGIC
# MAGIC 7. A test run writes to the real tables. Medium.
# MAGIC 8. Gold gets one write for every day that was ever loaded. Medium.
# MAGIC
# MAGIC ## The three totals
# MAGIC Here is the answer to "but the numbers are right". The same week gives three different totals:
# MAGIC
# MAGIC - **$900,218.87** when it is loaded in one run, as Ilse tested it.
# MAGIC - **$914,805.25** when it is loaded one night at a time, as the job would do it.
# MAGIC - **$362,046.04** with app 5.0 on every phone. That is the worst case, because phones update over days.

# COMMAND ----------

# ✅ SOLUTION: The three totals
# totals = spark.sql("""
#     WITH paid AS (
#         SELECT DISTINCT event_id, source_file, platform, amount
#         FROM kettlemoss_shop.bronze.events
#         WHERE event_type = 'purchase' AND customer_id >= 1000 AND amount IS NOT NULL
#     ), once AS (
#         SELECT DISTINCT event_id, platform, amount FROM paid
#     )
#     SELECT (SELECT SUM(amount) FROM once) AS in_one_run,
#            (SELECT SUM(amount) FROM paid) AS night_by_night,
#            (SELECT SUM(amount) FROM once WHERE platform = 'web') AS web_only
# """).first()
# print(f"Revenue as tested: {totals['in_one_run']:,} (expect 900,218.87)")
# print(f"Revenue when loaded night by night: {totals['night_by_night']:,} (expect 914,805.25)")
# print(f"Revenue when every phone has app 5.0: {totals['web_only']:,} (expect 362,046.04)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The six comments for Ilse
# MAGIC Here are the six findings that block the merge, one comment each. Compare them with yours. You don't have to apply any fix.
# MAGIC
# MAGIC ### 1. Everybody in the company can read bronze
# MAGIC **Blocks the merge:** customer email addresses are open to every account · critical
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, the cell with the `GRANT`
# MAGIC
# MAGIC **What happens:** The grant is on the whole catalog. It covers every schema in it, today and later, so it also opens `bronze.events` with its `email` column. `account users` is everybody in the company, but the pull request names only marketing and the analysts.
# MAGIC
# MAGIC All 199,428 rows of bronze carry an address. The test ran this cell, so they are open now, not only after the merge. Taking the grant back does not take back what somebody copied in the meantime. So also tell whoever is responsible for data protection, and ask who has read the table since the test.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC Run this once, today. As long as the wide grant stands, narrower ones change nothing:
# MAGIC
# MAGIC ```sql
# MAGIC REVOKE USE CATALOG, USE SCHEMA, SELECT ON CATALOG kettlemoss_shop FROM `account users`
# MAGIC ```
# MAGIC
# MAGIC In the notebook, replace the `GRANT` line with this:
# MAGIC
# MAGIC ```python
# MAGIC # At work: the groups, for example ["marketing", "analysts"]. On Free Edition: your own user.
# MAGIC READERS = [spark.sql("SELECT current_user()").first()[0]]
# MAGIC for reader in READERS:
# MAGIC     spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{reader}`")
# MAGIC     for schema in ("silver", "gold"):
# MAGIC         spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {CATALOG}.{schema} TO `{reader}`")
# MAGIC ```
# MAGIC
# MAGIC Ask marketing whether gold is enough for them. Silver has one row for every event of a customer.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** `SHOW GRANTS ON CATALOG kettlemoss_shop` has no line for `account users`. At work, also check that an analyst can read silver and not bronze.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because it is one line at the end, after the interesting part, and its comment gives a good reason.
# MAGIC - **Somebody writes it** because a first try, with a grant on gold alone, still gives people an error when `USE SCHEMA` is missing. The grant on the catalog works at once.
# MAGIC - **The principle:** grant what people need on the smallest thing that holds it. A grant on a catalog also covers the tables nobody has built yet.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The addresses in bronze
# display(spark.sql("SHOW GRANTS ON CATALOG kettlemoss_shop"))
# rows = spark.sql("SELECT COUNT(email) FROM kettlemoss_shop.bronze.events").first()[0]
# print(f"Bronze rows with an email address: {rows:,} (expect 199,428)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Email addresses reach silver inside the URL
# MAGIC **Blocks the merge:** personal data is in a table the pull request calls free of it · critical
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, `save_clean_events`, the `select`
# MAGIC
# MAGIC **What happens:** The code drops the `email` column but keeps `page_url` as it came. The links in the newsletter carry `&email=`, so the address is still in the URL. Silver holds 1,149 such rows, with the addresses of 1,133 customers. They start on 5 March, the first newsletter Thursday in the data, and each newsletter adds more.
# MAGIC
# MAGIC Whoever exports or copies silver takes the addresses along. And if somebody lists the tables with email addresses, silver won't be on the list. What was copied can't be called back.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC For new rows, keep the page and drop everything from the question mark on. In the `select`, put this in place of the line that starts with `"page_url"`:
# MAGIC
# MAGIC ```python
# MAGIC F.split("page_url", r"\?")[0].alias("page_url"), "amount", "event_ts", "event_date"))
# MAGIC ```
# MAGIC
# MAGIC If marketing needs `utm_source`, put it into a column of its own first.
# MAGIC
# MAGIC For the rows that are already in silver, run this once. The stream has already read them from bronze, so the pipeline won't touch them again:
# MAGIC
# MAGIC ```sql
# MAGIC UPDATE kettlemoss_shop.silver.events
# MAGIC SET page_url = split(page_url, '[?]')[0]
# MAGIC WHERE page_url LIKE '%?%'
# MAGIC ```
# MAGIC
# MAGIC The old data files of the silver table still hold the addresses. To remove them too, run `REORG TABLE kettlemoss_shop.silver.events APPLY (PURGE)`. Then run `VACUUM` once those files are past their retention, 7 days by default.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** a search for `@` in `silver.events` finds 0 rows, also after the next newsletter.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because the comment says "no email from here on", and for the column that is true.
# MAGIC - **Somebody writes it** because a URL does not look like personal data, and the first rows of the table show clean ones.
# MAGIC - **The principle:** look for personal data in the values, not in the column names. In real URLs, search for `%40` as well as `@`, because an `@` is often written that way there.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The addresses in silver
# found = spark.sql("""
#     SELECT COUNT(*) AS addresses, COUNT(DISTINCT customer_id) AS customers, MIN(event_date) AS first_day
#     FROM kettlemoss_shop.silver.events
#     WHERE page_url LIKE '%@%'
# """).first()
# print(f"Email addresses in silver: {found['addresses']:,} (expect 1,149)")
# print(f"Customers they belong to: {found['customers']:,} (expect 1,133)")
# print(f"First day: {found['first_day']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Purchases from app 5.0 vanish
# MAGIC **Blocks the merge:** paid orders are treated as never paid · critical
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, `save_clean_events`, the filter on `amount`
# MAGIC
# MAGIC **What happens:** App 5.0 sends the amount as `{"value": 70.54, "currency": "USD"}`. The schema wants a number, so `amount` stays empty and the value goes to `_rescued_data`. The filter then takes the empty amount for "never paid" and drops the purchase.
# MAGIC
# MAGIC This has happened since 5 March, in 113 lines: 110 purchases and their repeats. All of them are staff orders, which are left out anyway, so this week's revenue is right.
# MAGIC
# MAGIC From 16 March on, a customer's app purchases drop out of the report as soon as the phone updates. In the test week, customers paid $538,172.83 of $900,218.87 in the app. So once everybody has updated, 59.8% of the revenue of a week like this one is missing, and the job is still green. You can repair it later, because bronze keeps the value.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC Read both shapes of the amount before the filter. Replace the line `clean = (batch_df` with this:
# MAGIC
# MAGIC ```python
# MAGIC     amount_from_new_app = F.when(
# MAGIC         F.get_json_object("_rescued_data", "$.amount.currency") == "USD",
# MAGIC         F.get_json_object("_rescued_data", "$.amount.value").try_cast("decimal(10,2)"))
# MAGIC     clean = (batch_df
# MAGIC         .withColumn("amount", F.coalesce("amount", amount_from_new_app))
# MAGIC ```
# MAGIC
# MAGIC Then ask the app team to settle on one shape. `amount` is in USD, so a purchase in any other currency still gets no amount. The fix for finding 6 sets such a purchase aside where you can see it. Nothing in silver needs a repair, because no customer has 5.0 yet.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** with the fix, all 113 rescued lines have an amount. The query below checks that on bronze. Gold can't show it, because it is the same before and after.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because `_rescued_data` is switched on, which looks like the careful choice. It is easy to overlook that `01_2_Clean_And_Summarize` never reads it.
# MAGIC - **Somebody writes it** because "a purchase without an amount was never paid" was true until 5 March. The 375 failed payments of the week still show it.
# MAGIC - **The principle:** a safety net that nobody looks into is no safety net.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The purchases of app 5.0
# display(spark.sql("""
#     SELECT event_type, app_version, customer_id < 1000 AS is_staff, COUNT(*) AS lines,
#            COUNT(DISTINCT event_id) AS events, MIN(DATE(event_ts)) AS first_day
#     FROM kettlemoss_shop.bronze.events
#     WHERE _rescued_data IS NOT NULL
#     GROUP BY ALL
# """))
# rescued = spark.sql("""
#     SELECT COUNT_IF(amount IS NULL) AS as_it_is,
#            COUNT_IF(amount IS NULL AND customer_id >= 1000) AS from_customers,
#            COUNT_IF(COALESCE(amount,
#                              CASE WHEN get_json_object(_rescued_data, '$.amount.currency') = 'USD'
#                                   THEN TRY_CAST(get_json_object(_rescued_data, '$.amount.value') AS DECIMAL(10,2)) END) IS NULL) AS with_fix
#     FROM kettlemoss_shop.bronze.events
#     WHERE event_type = 'purchase' AND _rescued_data IS NOT NULL
# """).first()
# print(f"Rescued purchase lines without an amount, as the code stands: {rescued['as_it_is']} (expect 113)")
# print(f"Of these from customers: {rescued['from_customers']} (expect 0)")
# print(f"Rescued purchase lines without an amount, with the fix: {rescued['with_fix']} (expect 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Repeats are only removed within one batch
# MAGIC **Blocks the merge:** purchases are counted twice from the first night on · critical
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, `save_clean_events`, the last line
# MAGIC
# MAGIC **What happens:** `dropDuplicates` sees only the rows of one batch. The test loaded seven nights at once, so all repeats sat in the same batch.
# MAGIC
# MAGIC The job loads one night at a time. But 2,949 events come again in the file of the next night, because the phone was offline until after midnight. `dropDuplicates` never sees both copies together, so both end up in silver. This starts with the first run on 10 March: the file of 9 March can repeat events of 8 March, and those are already in silver.
# MAGIC
# MAGIC Over the test week, the job would have counted 248 purchases twice. That is $14,586.38 or 1.6% too much, for a total of $914,805.25. The money lands on a day that was already reported, so yesterday's number changes after people have used it.
# MAGIC
# MAGIC The append can double rows in a second way: when a batch stops after the write and runs again, its rows go in twice. Both can be repaired, because bronze keeps every row.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC Insert only events that are not in the table yet, and keep the `dropDuplicates` for repeats within a batch. Replace the last line of the function with this:
# MAGIC
# MAGIC ```python
# MAGIC     from delta.tables import DeltaTable
# MAGIC     (DeltaTable.forName(batch_df.sparkSession, f"{CATALOG}.silver.events").alias("t")
# MAGIC         .merge(clean.alias("s"), "t.event_date = s.event_date AND t.event_id = s.event_id")
# MAGIC         .whenNotMatchedInsertAll()
# MAGIC         .execute())
# MAGIC ```
# MAGIC
# MAGIC Why not a watermark? It has to guess how late a repeat can come, and it does not protect this append when a batch runs again. `event_date` is in the match because it is the same in every repeat, and it can help Delta skip files as silver grows.
# MAGIC
# MAGIC Today nothing in silver needs a repair, because the test loaded everything in one run. If the job has already run without the fix, build silver again from bronze:
# MAGIC
# MAGIC 1. Put the fixes in and stop the job.
# MAGIC 2. Empty `silver.events` and delete the checkpoint folder `/Volumes/kettlemoss_shop/landing/checkpoints/clean_events`.
# MAGIC 3. Run `01_2_Clean_And_Summarize`. It now reads all of bronze again.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** the seven nights, loaded in seven runs, still add up to $900,218.87. Loading the whole week in one run proves nothing here, because the old code gets that total right too.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Try it yourself, about 10 minutes each time you run the cell</summary>
# MAGIC
# MAGIC Copy the code into a new cell at the end of this notebook and run it. It runs the setup again and puts the 14 files aside. Then it brings them back one night at a time and runs both pipeline notebooks after each night.
# MAGIC
# MAGIC ```python
# MAGIC events = "/Volumes/kettlemoss_shop/landing/events"
# MAGIC waiting = "/Volumes/kettlemoss_shop/landing/checkpoints/waiting"
# MAGIC
# MAGIC dbutils.notebook.run("./00_Setup_Environment", 1800)
# MAGIC
# MAGIC # Put all files aside
# MAGIC dbutils.fs.mkdirs(waiting)
# MAGIC names = [f.name for f in dbutils.fs.ls(events)]
# MAGIC for name in names:
# MAGIC     dbutils.fs.mv(f"{events}/{name}", f"{waiting}/{name}")
# MAGIC
# MAGIC # Bring them back night by night. The date is part of the name: events_app_2026-03-02.json
# MAGIC for night in sorted({name[-15:-5] for name in names}):
# MAGIC     for platform in ("app", "web"):
# MAGIC         name = f"events_{platform}_{night}.json"
# MAGIC         dbutils.fs.mv(f"{waiting}/{name}", f"{events}/{name}")
# MAGIC     dbutils.notebook.run("./01_1_Load_Events", 1800)
# MAGIC     dbutils.notebook.run("./01_2_Clean_And_Summarize", 1800)
# MAGIC     print(f"Loaded the files of {night}")
# MAGIC
# MAGIC total = spark.sql("SELECT SUM(revenue) FROM kettlemoss_shop.gold.daily_sales").first()[0]
# MAGIC print(f"Revenue after seven runs: {total:,}")
# MAGIC ```
# MAGIC
# MAGIC With Ilse's code you get $914,805.25. Then put the fix into `01_2_Clean_And_Summarize` and run the cell again. It starts over, and now you get $900,218.87.
# MAGIC
# MAGIC To go back to the tables of the test, run `00_Setup_Environment` and both pipeline notebooks.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because there is a dedup, it has the right key, and the total matches to the cent.
# MAGIC - **Somebody writes it** because it passes the test, and the test was the whole week.
# MAGIC - **The principle:** a test has to bring the data the way production does. One run that loads seven nights says little about seven runs.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The repeats
# again = spark.sql("""
#     SELECT COUNT(*) FROM (
#         SELECT event_id FROM kettlemoss_shop.bronze.events
#         GROUP BY event_id
#         HAVING COUNT(DISTINCT source_file) > 1)
# """).first()[0]
# print(f"Events that come again in a later file: {again:,} (expect 2,949)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. The summary can fail while the job stays green
# MAGIC **Blocks the merge:** the report is old and nobody is told · high
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, the `except` around the daily summary
# MAGIC
# MAGIC **What happens:** The `except` prints the error and goes on. The notebook ends without an error, so the job reports success and no alert goes out. Gold keeps yesterday's rows, or gets some of the days and not the others. Marketing notices first, maybe days later. Running the summary again repairs it.
# MAGIC
# MAGIC The two streams stand outside the `try`: when one of them fails, the notebook stops as it should.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC Let it fail. Add `raise` below the `print`:
# MAGIC
# MAGIC ```python
# MAGIC     print(f"Daily summary failed: {e}")
# MAGIC     raise
# MAGIC ```
# MAGIC
# MAGIC Then set a notification for failed runs on the job.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** you put an error into the summary on purpose, the run fails and somebody gets the message.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because a `try` with a message looks like care.
# MAGIC - **Somebody writes it** because they did not want the summary to stop a load that had already worked.
# MAGIC - **The principle:** a job has one way to say that something went wrong, and that is to fail.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Rows are left out and nobody can see how many
# MAGIC **Blocks the merge:** purchases are dropped and nothing counts them · high
# MAGIC
# MAGIC **Place:** `01_2_Clean_And_Summarize`, `save_clean_events`, next to the filter on `amount`
# MAGIC
# MAGIC **What happens:** The filter removes purchases without an amount. Nothing sets them aside and nothing counts them. This week it removed 375 failed payments of customers, about 54 a night, and rightly so.
# MAGIC
# MAGIC With app 5.0 on every phone, it would remove up to 8,855 good purchases a week just as silently. The fix for finding 3 covers that one shape of the amount. If the app changes the shape again, nobody would see it either. Nothing is lost for good, because bronze still has the rows.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix</summary>
# MAGIC
# MAGIC Split the rows instead of dropping some: purchases without an amount go to `silver.rejected_events`, each with a reason. The code below does that. In it, `customers` holds the rows after the amount fix from finding 3, the dedup and the staff filter:
# MAGIC
# MAGIC ```python
# MAGIC     no_amount = (F.col("event_type") == "purchase") & F.col("amount").isNull()
# MAGIC     reason = (F.when(F.get_json_object("_rescued_data", "$.amount").isNull(), "no amount")
# MAGIC         .otherwise("amount not readable"))
# MAGIC     rejected = (customers.filter(no_amount)
# MAGIC         .select("event_id", "customer_id", "app_version", "source_file", reason.alias("reason")))
# MAGIC ```
# MAGIC
# MAGIC The rest goes to `silver.events` as before. The whole function stands under "All fixes together".
# MAGIC
# MAGIC Then let the run fail on any amount that can't be read. Put this into a new last cell of the notebook, so that gold is written first:
# MAGIC
# MAGIC ```python
# MAGIC unreadable = (spark.table(f"{CATALOG}.silver.rejected_events")
# MAGIC     .filter("reason = 'amount not readable'")
# MAGIC     .count())
# MAGIC if unreadable:
# MAGIC     raise RuntimeError(f"Purchases with an amount nobody can read: {unreadable}. See silver.rejected_events")
# MAGIC ```
# MAGIC
# MAGIC Every run stays red until somebody has added those purchases to `silver.events` and deleted their rows from `silver.rejected_events`.
# MAGIC
# MAGIC Watch the number of `no amount` per night too, and look into it when it is far above 54. If the app gives the field another name, only that number shows it.
# MAGIC
# MAGIC The staff filter also drops rows without a customer id. This week has none, but you can send them to `silver.rejected_events` too.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Done when:** the test week, loaded again, puts 375 rows into `silver.rejected_events`, none of them from app 5.0. And a row with `amount not readable` makes the run fail or sends somebody a message.
# MAGIC
# MAGIC <details>
# MAGIC <summary>Why it is easy to miss</summary>
# MAGIC
# MAGIC - **A reviewer misses it** because the rule is right and has a comment. No line in the code points to the count that is missing.
# MAGIC - **Somebody writes it** because a filter is one line. For a second table, the team first has to agree who looks at it.
# MAGIC - **The principle:** count what a pipeline leaves out, note the reason, and put both where somebody sees them.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The purchases left out
# left_out = spark.sql("""
#     SELECT COUNT(DISTINCT event_id)
#     FROM kettlemoss_shop.bronze.events
#     WHERE event_type = 'purchase' AND amount IS NULL AND customer_id >= 1000
# """).first()[0]
# print(f"Customer purchases left out: {left_out} (expect 375)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The two tickets
# MAGIC The last two findings expose no personal data, and by themselves they put no wrong number into the nightly report. Both are medium, and the merge doesn't have to wait for them. Still, do 7 first, because then Ilse can try the other fixes without touching the real tables.
# MAGIC
# MAGIC | Finding | What it costs | Ticket |
# MAGIC |---|---|---|
# MAGIC | 7. A test run writes to the real tables (medium). Both notebooks, the line `CATALOG = "kettlemoss_shop"` | Whoever fixes findings 1 to 6 has to try it on the tables marketing reads. A test also moves the real checkpoints on. The next nightly run then skips the files that half-finished code has already loaded | Make the catalog a parameter of the job |
# MAGIC | 8. One write for every day that was ever loaded (medium). `01_2_Clean_And_Summarize`, the loop over `days` | Every night the loop writes gold once for each day in silver, old days too. That is 7 writes today and 365 a night after a year, for two rows each | Write all days with one query |
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix for 7</summary>
# MAGIC
# MAGIC In both notebooks, replace the `CATALOG` line with the code below. The lab has only one catalog, so it is the default here. At work, make a test catalog the default and let the job pass the real one. The test catalog needs the same schemas and volumes, and a few files to load.
# MAGIC
# MAGIC ```python
# MAGIC dbutils.widgets.text("catalog", "kettlemoss_shop")
# MAGIC CATALOG = dbutils.widgets.get("catalog")
# MAGIC ```
# MAGIC
# MAGIC This one is easy to miss, because a constant at the top looks like good style.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Fix for 8</summary>
# MAGIC
# MAGIC Replace everything from `days = [` to the end of the loop with the code below. Readers then never see half of an update. The new code rewrites the whole table, so a day that somebody deletes from silver also disappears from gold.
# MAGIC
# MAGIC ```python
# MAGIC     (silver
# MAGIC         .groupBy("event_date", "platform")
# MAGIC         .agg(F.count(F.when(F.col("event_type") == "view", 1)).alias("page_views"),
# MAGIC              F.count(F.when(F.col("event_type") == "signup", 1)).alias("signups"),
# MAGIC              F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
# MAGIC              F.sum("amount").alias("revenue"))
# MAGIC         .write.mode("overwrite")
# MAGIC         .saveAsTable(f"{CATALOG}.gold.daily_sales"))
# MAGIC ```
# MAGIC
# MAGIC The loop is easy to miss, because the `replaceWhere` inside it is a good idea for a rerun.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✅ SOLUTION: The writes per night
# writes = spark.sql("SELECT COUNT(DISTINCT event_date) FROM kettlemoss_shop.silver.events").first()[0]
# print(f"Writes to gold per night, today: {writes} (expect 7)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## All fixes together
# MAGIC Fixes 2, 3, 4 and 6 change the same function, `save_clean_events`. Here it is with all four in it. The fixes for 1, 5, 7 and 8 go into other places, and so does the last cell of fix 6. Each of them stands above, under its finding.
# MAGIC
# MAGIC <details>
# MAGIC <summary>The whole function</summary>
# MAGIC
# MAGIC Replace the old function with this code. Before the function, it creates the new table and adds a small helper, `insert_new`:
# MAGIC
# MAGIC ```python
# MAGIC from delta.tables import DeltaTable
# MAGIC
# MAGIC # next to the other CREATE TABLE statements
# MAGIC spark.sql(f"""
# MAGIC     CREATE TABLE IF NOT EXISTS {CATALOG}.silver.rejected_events (
# MAGIC         event_id STRING, customer_id BIGINT, app_version STRING, source_file STRING, reason STRING)
# MAGIC """)
# MAGIC
# MAGIC def insert_new(rows, table, match):
# MAGIC     (DeltaTable.forName(rows.sparkSession, f"{CATALOG}.silver.{table}").alias("t")
# MAGIC         .merge(rows.alias("s"), match)
# MAGIC         .whenNotMatchedInsertAll()
# MAGIC         .execute())
# MAGIC
# MAGIC
# MAGIC def save_clean_events(batch_df, batch_id):
# MAGIC     amount_from_new_app = F.when(
# MAGIC         F.get_json_object("_rescued_data", "$.amount.currency") == "USD",
# MAGIC         F.get_json_object("_rescued_data", "$.amount.value").try_cast("decimal(10,2)"))
# MAGIC     customers = (batch_df
# MAGIC         .withColumn("amount", F.coalesce("amount", amount_from_new_app))
# MAGIC         .dropDuplicates(["event_id"])
# MAGIC         # ids below 1000 are staff accounts
# MAGIC         .filter(F.col("customer_id") >= 1000))
# MAGIC
# MAGIC     no_amount = (F.col("event_type") == "purchase") & F.col("amount").isNull()
# MAGIC     reason = (F.when(F.get_json_object("_rescued_data", "$.amount").isNull(), "no amount")
# MAGIC         .otherwise("amount not readable"))
# MAGIC     rejected = (customers.filter(no_amount)
# MAGIC         .select("event_id", "customer_id", "app_version", "source_file", reason.alias("reason")))
# MAGIC     clean = (customers.filter(~no_amount)
# MAGIC         .withColumn("event_date", F.to_date("event_ts"))
# MAGIC         .select("event_id", "event_type", "customer_id", "platform",
# MAGIC                 F.split("page_url", r"\?")[0].alias("page_url"),
# MAGIC                 "amount", "event_ts", "event_date"))
# MAGIC
# MAGIC     insert_new(rejected, "rejected_events", "t.event_id = s.event_id")
# MAGIC     insert_new(clean, "events", "t.event_date = s.event_date AND t.event_id = s.event_id")
# MAGIC ```
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC To check it, run `00_Setup_Environment` and both pipeline notebooks again. The total is still $900,218.87, and `silver.rejected_events` has 375 rows. Both numbers come out the same without fixes 2, 3 and 4. For 2, use the "Done when" of the finding. Check 3 against the code above. For 4, run the cell under "Try it yourself".

# COMMAND ----------

# MAGIC %md
# MAGIC ## Looked at and left alone
# MAGIC A good review also says what is fine. These four can look like problems, and you don't have to change them:
# MAGIC
# MAGIC - **Gold is worked out from all of silver every night.** That reads 188,763 rows to write 14, which is fine at this size. Only the loop is a problem. Look again when silver has hundreds of millions of rows.
# MAGIC - **`availableNow` instead of a stream that always runs.** Marketing looks once a day, so one run a night is enough.
# MAGIC - **No `OPTIMIZE`.** Predictive optimization does this for managed tables. Check that it is on, and don't write a job for it.
# MAGIC - **A fixed schema instead of an inferred one.** That is a choice, not a mistake. A value that does not fit is kept in `_rescued_data`, and that is enough as long as somebody reads it. A broken line of JSON is another case: it does not land there.
# MAGIC
# MAGIC One thing is a question, not a mistake: the days are counted in UTC, so a late evening order in the US counts for the next day. The shop's own report must count them the same way, or its daily totals would not match. Ask marketing once, before the first report, whether these are the days they mean.

# COMMAND ----------

# MAGIC %md
# MAGIC ## The order, and why
# MAGIC Findings 1 to 6 all block the merge, but Ilse still needs to know where to start. Ask three questions about each: What is the most it can cost, and from when? Who would notice? Can it be undone? What can't be undone comes first, then what costs most.
# MAGIC
# MAGIC | Finding | The most it can cost, from when | Who notices | Can it be undone? |
# MAGIC |---|---|---|---|
# MAGIC | 1. Everybody can read bronze | 199,428 rows with an address, since the test ran | nobody | no, a copy stays a copy |
# MAGIC | 2. Addresses in silver | 1,149 rows of 1,133 customers so far, events from 5 March on, more with each newsletter | nobody | no, a copy stays a copy |
# MAGIC | 3. Purchases from app 5.0 vanish | up to 59.8% of revenue, from 16 March | whoever wonders about the revenue | yes, bronze keeps the value |
# MAGIC | 4. Repeats counted again | 1.6% too much revenue, from the first nightly run on 10 March | marketing, when yesterday's number changes | yes, build silver again from bronze |
# MAGIC | 5. The summary fails and the job is green | an old report, from the first night it fails | marketing, days later | yes, run it again |
# MAGIC | 6. Nobody sees what is left out | hides the next problem like finding 3 | nobody | yes, bronze keeps the rows |
# MAGIC
# MAGIC Is your order different? Find the question you answered differently. A good reviewer may differ in two places. Finding 3 does no harm before 16 March, so it can follow within the week, with that date on the ticket. Finding 6 can follow once 3 is fixed.
# MAGIC
# MAGIC Some findings also make each other worse:
# MAGIC
# MAGIC - **3 is silent because of 6.** If somebody counted what is left out, the new app would show up on the first night.
# MAGIC - **5 makes the others worse.** When bad data stops the summary, the job stays green and nobody looks.
# MAGIC - **1 and 2 need both fixes.** With only the grant repaired, everybody who may read silver still gets the addresses.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Two messages to send
# MAGIC Now tell Ilse and marketing the result, in a few sentences each.
# MAGIC
# MAGIC **To Ilse:** "Since your test, every account in the company can read our customers' email addresses. The grant has to go today. Your total is right, I get $900,218.87 too. But loaded night by night, the same week gives $914,805.25. With app 5.0 on every phone, it gives $362,046.04. So I'd like the six fixes in before the job starts."
# MAGIC
# MAGIC **To marketing:** "Today you get the daily sales of 2 to 8 March as a list, right to the cent. One question: the days are counted in UTC, so a late evening order counts for the next day. Are those the days you mean? The nightly report starts once six fixes are in. I expect that on Thursday 12 March. Until then I'll send you each new day by hand, counted from the raw events with every purchase once."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Score your review
# MAGIC Now score your own review. The most you can get is 16 points, and what you wrote down in part 2 counts too.
# MAGIC
# MAGIC Findings 1, 2, 3, 4 and 6 count in full only with a number you queried. Without one, they give half a point. For finding 1, the output of `SHOW GRANTS` is enough.
# MAGIC
# MAGIC | Finding | Counts in full, if you wrote | Half a point, if you only wrote | No points, if you only wrote |
# MAGIC |---|---|---|---|
# MAGIC | 1 | **2 points:** the grant covers bronze and its addresses, with `SHOW GRANTS` or the number of rows | "the grant is too broad" | - |
# MAGIC | 2 | **2 points:** addresses are in `page_url` in silver, with the number of rows | "a URL may contain personal data" | - |
# MAGIC | 3 | **2 points:** purchases from app 5.0 have their amount in `_rescued_data` and are dropped, and customers are hit from 16 March, with one number: 113 lines, 110 purchases or $362,046.04 | "monitor `_rescued_data`". Also "we lost 113 orders", because those are staff orders | - |
# MAGIC | 4 | **2 points:** a repeat in the file of the next night is counted again, with one number: 2,949 events, 248 purchases or $914,805.25 | "`dropDuplicates` only works per batch", or "the append is not safe when a batch runs again" | - |
# MAGIC | 5 | **1 point:** the error is caught, so the job is green and the report is old | - | "improve the error handling" |
# MAGIC | 6 | **2 points:** purchases without an amount disappear and nobody can see how many, with any count you queried | "add data quality checks" | - |
# MAGIC | 7 | **Half a point:** the fixed catalog means that a test run touches the real tables or the checkpoints | - | "hardcoded value" |
# MAGIC | 8 | **Half a point:** the number of writes grows with every day in silver | - | "avoid loops" |
# MAGIC
# MAGIC These give one point each:
# MAGIC
# MAGIC - **Both totals** worked out.
# MAGIC - **The right call on what blocks the merge.** Look only at the findings you have: 1 to 5 block it, 8 doesn't. For 3, a ticket that names 16 March is fine too. Findings 6 and 7 can be either, if you give a reason.
# MAGIC - **One thing left alone,** with a reason.
# MAGIC - **One sensible finding that is not on the list,** with its line and what it costs. For example: a night without a file also ends green.
# MAGIC
# MAGIC Now add up your points:
# MAGIC
# MAGIC | Points | Level |
# MAGIC |---|---|
# MAGIC | 10 or more, and at least two of findings 1 to 4 have a number | senior |
# MAGIC | 10 or more without that, or 7 to 9.5 | strong mid-level |
# MAGIC | 4 to 6.5 | growing |
# MAGIC | under 4 | read this review once more, then open the code again |
# MAGIC
# MAGIC An AI assistant can name most of these problems from the code. Only the data shows which ones really happen, since when and what they cost. Did an assistant name them for you? If you run its queries and read what comes back, the points for the numbers are yours.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Five questions for your next pull request
# MAGIC The total was right to the cent, and the pull request still was not ready. The eight findings come down to five questions, and you can ask them about any pipeline:
# MAGIC
# MAGIC 1. What did the test never contain: a second run, the next version, a step that fails?
# MAGIC 2. What does each cell do on the second night?
# MAGIC 3. What is dropped or set aside, and who looks at it?
# MAGIC 4. A column was dropped. Where else can its values be?
# MAGIC 5. Who can read the result, and can that be undone?
# MAGIC
# MAGIC No data to query? Then name the query you would run, and the result that would make you block the merge.
# MAGIC
# MAGIC Now practice telling this review out loud, in two minutes, the way you would in a job interview. Say that it was a practice review. Say what the pull request claimed, what you checked and what you found. Then say what you blocked and what you let go.
