# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 4: JSON orders, double charges and website visits - Solutions
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5
# MAGIC
# MAGIC Here are more hints, the solutions and the common mistakes. Try each task before you read on. If you ran `hint(1)`, `hint(2)` or `hint(3)` in the round, you already know Hint 1 of that exercise.
# MAGIC
# MAGIC Want to run a cell here? First run the two set-up cells in the round once, so the tables exist.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_4"
BASE_SCHEMA = "live_interview"

spark.sql("SET TIME ZONE 'UTC'")  # a day is a day in UTC here, as in the round

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Sales per product from the app's JSON orders
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(1)`: one row per message with its order id, no items yet.
# MAGIC 2. Three steps, and their order decides the result: put aside what you can't read, keep the newest message of each order, and only then turn the items into rows.
# MAGIC 3. `try_parse_json` gives `NULL` for text that isn't valid JSON. `F.from_json` with a schema turns the rest into columns. `F.row_number()` per `order_id`, sorted by `sent_at` descending, finds the newest message. `F.explode` makes one row per item.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Reading the text with `from_json` and going on. The cut-off message gives you empty fields and no error, and `explode` drops it. The total is still 365, but nobody knows that an order is missing. Find the message with `try_parse_json(body) IS NULL`.
# MAGIC - Counting both messages of `A3`. DESK shows 400 and LAMP 145, and the total is 595.
# MAGIC - Sorting by `message_id`. The older message of `A3` has the higher number, so DESK shows 400 and the total is 565.
# MAGIC - `explode` first, then one row per order. `A1` and `A6` have two items each, and you lose one of them.
# MAGIC - `explode_outer` instead of `explode`. The order without items comes back as a row without a product.

# COMMAND ----------

# EXERCISE_KEY: round4_ex1
from pyspark.sql import Window
from pyspark.sql import functions as F

messages = spark.table(f"{CATALOG}.{SCHEMA}.messages")

# Put aside what can't be read, and say so
unreadable = messages.filter("try_parse_json(body) IS NULL")
display(unreadable)

# The newest message of each order
schema = "order_id STRING, items ARRAY<STRUCT<sku STRING, qty INT, price DECIMAL(10,2)>>"
newest_first = Window.partitionBy("order_id").orderBy(F.col("sent_at").desc())
orders = (
    messages.filter("try_parse_json(body) IS NOT NULL")
    .withColumn("parsed", F.from_json("body", schema))
    .select("sent_at", "parsed.order_id", "parsed.items")
    .withColumn("position", F.row_number().over(newest_first))
    .filter("position = 1")
)

# One row per item, then one row per product
sales = (
    orders.select(F.explode("items").alias("item"))
    .groupBy("item.sku")
    .agg(F.sum(F.col("item.qty") * F.col("item.price")).alias("revenue"))
)
sales.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.sales_per_product")

# COMMAND ----------
# MAGIC %md
# MAGIC At work, also put aside messages where `order_id` or `items` is `NULL` after `from_json`. They are valid JSON, but a field is missing or renamed. `explode` drops an order whose `items` is `NULL`, without an error. An empty list is not `NULL`, so an order without items still counts.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Sales per product, another number
# MAGIC
# MAGIC **What is behind it**: message 4 arrived cut off, in the middle of its first item. Finance has that order, 180, from the payment provider. Finance's total is right, but nobody can split the 180 by product. So the report shows 365, split by product, with a line under it: one order of 180 is missing, products unknown.
# MAGIC
# MAGIC Of the 7 messages, 1 was replaced, 1 was put aside and 5 were used as orders. The order without items is one of those 5.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Your query does exactly one of three things with every message. Which three?
# MAGIC 2. Give each message a label before you count anything: put aside, replaced or used.
# MAGIC 3. Build the label with `F.when`: first `try_parse_json(body) IS NULL`, then a `row_number` above 1, and `otherwise` the message is used. Then count with one `.agg(...)` and an `F.count_if` per label.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Counting the orders after `explode`. The order without items has no row there, so you get 4 orders, and the counts don't add up to 7.
# MAGIC - Calling every message without items broken. That puts 2 messages aside, and one of them is a good order that sells nothing.

# COMMAND ----------

# EXERCISE_KEY: round4_cp1
from pyspark.sql import Window
from pyspark.sql import functions as F

newest_first = Window.partitionBy("order_id").orderBy(F.col("sent_at").desc())
labelled = (
    spark.table(f"{CATALOG}.{SCHEMA}.messages")
    .withColumn("order_id", F.from_json("body", "order_id STRING")["order_id"])
    .withColumn("position", F.row_number().over(newest_first))
    .withColumn(
        "label",
        F.when(F.expr("try_parse_json(body) IS NULL"), "put aside")
        .when(F.col("position") > 1, "replaced")
        .otherwise("used"),
    )
)
gap = labelled.agg(
    F.max(F.when(F.col("label") == "put aside", F.col("message_id"))).alias("message_id"),
    F.count("*").alias("messages_in"),
    F.count_if(F.col("label") == "replaced").alias("replaced"),
    F.count_if(F.col("label") == "put aside").alias("put_aside"),
    F.count_if(F.col("label") == "used").alias("orders_used"),
)
gap.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.sales_gap")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Customers who were charged twice
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(2)`: only the charges that took money, each number once, with the time of the charge before next to it.
# MAGIC 2. A charge goes back when the same customer paid the same amount shortly before. So compare each charge only with the one before it, not with every other charge.
# MAGIC 3. `SELECT DISTINCT` on the paid charges. Then `LAG(charged_at)` per `customer_id` and `amount`, sorted by `charged_at`. Keep the charges that are at most `INTERVAL 10 MINUTES` later, and add up the amounts per customer.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Joining the charges with themselves. Three charges make three pairs, so C2 gets 75 back and not 50, and the total is 150.
# MAGIC - Counting failed charges. The failed charge of C4 came one minute before the paid one, so C4 gets 80 back, and the total is 205.
# MAGIC - Not removing the row that was sent twice. C5 gets 30 back, and the total is 155.
# MAGIC - Leaving the amount out of the comparison. C6 bought for 15 and two minutes later for 20. C6 gets 20 back, and the total is 145.
# MAGIC - `<` instead of `<=` for the 10 minutes. The two charges of C7 are exactly 10 minutes apart, so C7 gets nothing, and the total is 90.
# MAGIC - Sorting by `charge_id`. C3's evening charge has the lower number, so the morning charge looks like a repeat. C3 gets 57 back, and the total is 182.

# COMMAND ----------

# EXERCISE_KEY: round4_ex2
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.refunds AS
    WITH paid AS (
        SELECT DISTINCT charge_id, customer_id, amount, charged_at
        FROM {CATALOG}.{SCHEMA}.charges
        WHERE status = 'paid'
    ),
    with_previous AS (
        SELECT customer_id, amount, charged_at,
            LAG(charged_at) OVER (PARTITION BY customer_id, amount ORDER BY charged_at) AS previous_at
        FROM paid
    )
    SELECT customer_id, SUM(amount) AS refund
    FROM with_previous
    WHERE charged_at <= previous_at + INTERVAL 10 MINUTES
    GROUP BY customer_id
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The first charge has no charge before it, so its `previous_at` is `NULL`. The comparison is then not true, and nobody gets that charge back.
# MAGIC
# MAGIC The solution in PySpark is under Checkpoint 2.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Double charges, the other language
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Go through your first query line by line. Each line has a partner in the other language.
# MAGIC 2. The window becomes an object of its own: per customer and amount, sorted by time.
# MAGIC 3. `.dropDuplicates(["charge_id"])`, `F.lag("charged_at").over(...)`, and `F.expr("INTERVAL 10 MINUTES")` for the limit.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Casting both times to `long` and comparing the difference with 10. The difference is in seconds, so nobody gets money back. Compare it with 600.

# COMMAND ----------

# EXERCISE_KEY: round4_cp2
from pyspark.sql import Window
from pyspark.sql import functions as F

same_charge = Window.partitionBy("customer_id", "amount").orderBy("charged_at")
refunds = (
    spark.table(f"{CATALOG}.{SCHEMA}.charges")
    .filter(F.col("status") == "paid")
    .dropDuplicates(["charge_id"])
    .withColumn("previous_at", F.lag("charged_at").over(same_charge))
    .filter(F.col("charged_at") <= F.col("previous_at") + F.expr("INTERVAL 10 MINUTES"))
    .groupBy("customer_id")
    .agg(F.sum("amount").alias("refund"))
)
refunds.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.refunds_again")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Double charges, another number
# MAGIC
# MAGIC **What is behind it**: you pay back 125, and finance wants to pay back 182. Finance counts the same amount on the same day as charged twice. C3 paid 57 in the morning (`X7`) and 57 in the evening (`X6`). Those are two purchases, and finance would pay back the evening one. You are right.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Compare finance's total with yours. Which customer has charges that add up to the difference?
# MAGIC 2. Finance also keeps the first charge and pays back the later one. It only allows more time between the two charges than you do.
# MAGIC 3. Start from your query that puts the charge before next to each charge. Keep the charges from the same day that are more than 10 minutes apart.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Handing in `X7`. It has the higher number, but it is the morning charge, and the first charge stays.
# MAGIC - Handing in both charges of C3. Finance would pay back one of them, not two.

# COMMAND ----------

# EXERCISE_KEY: round4_cp3
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.refunds_gap AS
    WITH paid AS (
        SELECT DISTINCT charge_id, customer_id, amount, charged_at
        FROM {CATALOG}.{SCHEMA}.charges
        WHERE status = 'paid'
    ),
    with_previous AS (
        SELECT charge_id, charged_at,
            LAG(charged_at) OVER (PARTITION BY customer_id, amount ORDER BY charged_at) AS previous_at
        FROM paid
    )
    SELECT charge_id
    FROM with_previous
    WHERE DATE(charged_at) = DATE(previous_at)
        AND charged_at > previous_at + INTERVAL 10 MINUTES
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: Website visits per day
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(3)`: only the page views, each with the time of the same user's view before it.
# MAGIC 2. You don't have to number the visits. It's enough to find the page views that start one: a user's first view, and each view after a long enough gap.
# MAGIC 3. `LAG(viewed_at)` per `user_id`, sorted by `viewed_at`, without the rows that have no user. Keep the views where that value is `NULL` or more than `INTERVAL 30 MINUTES` earlier, and count them per day.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Grouping by the day too early, for example `PARTITION BY user_id, DATE(viewed_at)`. A visit past midnight then starts again on the next day, and 2 May shows 5.
# MAGIC - Keeping the views without a user. All of them look like one person, and 2 May shows 4.
# MAGIC - `>=` instead of `>`. U1 has a gap of exactly 30 minutes, and 1 May shows 5.
# MAGIC - Sorting by `view_id`. The numbers of U1 are not in the order of time, and 1 May shows 5.
# MAGIC - Forgetting the `NULL`. The first visit of every user is gone, and you get 1 and 2.

# COMMAND ----------

# EXERCISE_KEY: round4_ex3
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.visits_per_day AS
    WITH views AS (
        SELECT viewed_at,
            LAG(viewed_at) OVER (PARTITION BY user_id ORDER BY viewed_at) AS previous_at
        FROM {CATALOG}.{SCHEMA}.page_views
        WHERE user_id IS NOT NULL
    )
    SELECT DATE(viewed_at) AS day, COUNT(*) AS visits
    FROM views
    WHERE previous_at IS NULL OR viewed_at > previous_at + INTERVAL 30 MINUTES
    GROUP BY DATE(viewed_at)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The same in PySpark:

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

per_user = Window.partitionBy("user_id").orderBy("viewed_at")
visits = (
    spark.table(f"{CATALOG}.{SCHEMA}.page_views")
    .filter(F.col("user_id").isNotNull())
    .withColumn("previous_at", F.lag("viewed_at").over(per_user))
    .filter(
        F.col("previous_at").isNull()
        | (F.col("viewed_at") > F.col("previous_at") + F.expr("INTERVAL 30 MINUTES"))
    )
    .groupBy(F.to_date("viewed_at").alias("day"))
    .agg(F.count("*").alias("visits"))
)
visits.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.visits_per_day")

# COMMAND ----------
# MAGIC %md
# MAGIC **A second way**: `session_window` groups the page views into visits for you. The Databricks docs don't say what it does with a gap of exactly 30 minutes. Apache Spark keeps such a gap in one visit, and that is the rule here. If you use it in an interview, say that you'd test this case. The next cell tests it: 1 May has to show 4.

# COMMAND ----------

display(spark.sql(f"""
    WITH visits AS (
        SELECT user_id, session_window(viewed_at, '30 minutes').start AS visit_start
        FROM {CATALOG}.{SCHEMA}.page_views
        WHERE user_id IS NOT NULL
        GROUP BY user_id, session_window(viewed_at, '30 minutes')
    )
    SELECT DATE(visit_start) AS day, COUNT(*) AS visits
    FROM visits
    GROUP BY DATE(visit_start)
    ORDER BY day
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Website visits per day in Tokyo
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Do the visits change, or only the day they belong to?
# MAGIC 2. Leave the part that finds the visits alone. Move the clock where you read the day.
# MAGIC 3. `DATE(from_utc_timestamp(viewed_at, 'Asia/Tokyo'))` instead of `DATE(viewed_at)`, in the `SELECT` and in the `GROUP BY`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `to_utc_timestamp`, or taking 9 hours off. That is the wrong way, and you get 6 and 1.
# MAGIC - Cutting the visits at midnight UTC and then moving the day. 2 May shows 7.
# MAGIC
# MAGIC `viewed_at + INTERVAL 9 HOURS` gives the same result here. In a place with summer time the difference changes during the year, so the name of the time zone is safer.

# COMMAND ----------

# EXERCISE_KEY: round4_cp4
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.visits_per_day_tokyo AS
    WITH views AS (
        SELECT viewed_at,
            LAG(viewed_at) OVER (PARTITION BY user_id ORDER BY viewed_at) AS previous_at
        FROM {CATALOG}.{SCHEMA}.page_views
        WHERE user_id IS NOT NULL
    )
    SELECT DATE(from_utc_timestamp(viewed_at, 'Asia/Tokyo')) AS day, COUNT(*) AS visits
    FROM views
    WHERE previous_at IS NULL OR viewed_at > previous_at + INTERVAL 30 MINUTES
    GROUP BY DATE(from_utc_timestamp(viewed_at, 'Asia/Tokyo'))
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Website visits, another number
# MAGIC
# MAGIC **What is behind it**: the web tool ends every visit at midnight. U2 came at 23:50 and U4 at 23:55, and both were still there after midnight, so the tool counts them on both days. Both numbers are right, once you name them: the tool counts the visits seen on a day, and you count the visits that started on it.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The web tool counts more visits for 2 May than you do. Which of your visits could it also see on that day?
# MAGIC 2. For this you need the visits themselves, with the first and the last page view of each.
# MAGIC 3. Number the visits: `COUNT_IF(<a new visit starts here>) OVER (PARTITION BY user_id ORDER BY viewed_at)`. Then take `MIN` and `MAX` of `viewed_at` per visit. Keep the visits where the two are on different days.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Handing in the first view after midnight, 00:10 and 00:05. That is where the web tool starts a new visit. In your count the visits started before midnight, at 23:50 and 23:55.
# MAGIC - Looking for users with page views on both days. That finds U1 too, who came back the next morning with a new visit.

# COMMAND ----------

# EXERCISE_KEY: round4_cp5
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.visits_gap AS
    WITH views AS (
        SELECT user_id, viewed_at,
            LAG(viewed_at) OVER (PARTITION BY user_id ORDER BY viewed_at) AS previous_at
        FROM {CATALOG}.{SCHEMA}.page_views
        WHERE user_id IS NOT NULL
    ),
    numbered AS (
        SELECT user_id, viewed_at,
            COUNT_IF(previous_at IS NULL OR viewed_at > previous_at + INTERVAL 30 MINUTES)
                OVER (PARTITION BY user_id ORDER BY viewed_at) AS visit_number
        FROM views
    )
    SELECT user_id, MIN(viewed_at) AS visit_start
    FROM numbered
    GROUP BY user_id, visit_number
    HAVING DATE(MIN(viewed_at)) < DATE(MAX(viewed_at))
""")
