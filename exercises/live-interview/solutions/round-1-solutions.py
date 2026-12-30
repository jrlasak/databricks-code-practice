# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 1: regions, open orders and a mailing list - Solutions
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5
# MAGIC
# MAGIC Here are more hints, the solutions and the common mistakes. Try each task before you read on. If you ran `hint(1)`, `hint(2)` or `hint(3)` in the round, you already know Hint 1 of that exercise.
# MAGIC
# MAGIC Want to run a cell here? First run the two set-up cells in the round once, so the tables exist.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_1"
BASE_SCHEMA = "live_interview"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Sales per region in March
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(1)`: every region first, with its March orders next to it.
# MAGIC 2. Every region has to survive, also when no order fits. So decide which table comes first, and where you filter the orders: before the join, in it or after it.
# MAGIC 3. `LEFT JOIN` from the customers to the orders, with the status and both dates in the `ON` part. Then one `SUM` per region. `COALESCE` turns an empty sum into 0.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Filtering the orders in `WHERE`, after the `LEFT JOIN`. East's only order is from February, so `WHERE` drops its row, and three regions are left.
# MAGIC - Counting only `completed` orders. Shipped orders are sales too, and without them North shows 320 and West 0.
# MAGIC - Leaving out `COALESCE`. East shows an empty value instead of 0.
# MAGIC - Losing the first or the last day. `> '2026-03-01'` drops 1 March, and South shows 50. `< '2026-03-31'` drops 31 March, and North shows 320.

# COMMAND ----------

# EXERCISE_KEY: round1_ex1
# Your decision: orders that fit no region are left out, and you say so
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.sales_per_region AS
    SELECT c.region, COALESCE(SUM(o.amount), 0) AS revenue
    FROM {CATALOG}.{SCHEMA}.customers c
    LEFT JOIN {CATALOG}.{SCHEMA}.orders o
        ON o.customer_id = c.customer_id
        AND o.status <> 'cancelled'
        AND o.order_date >= '2026-03-01'
        AND o.order_date < '2026-04-01'
    GROUP BY c.region
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The query above leaves out the orders that fit no region. Showing them in a row of their own is just as good, and the check accepts any label for that row. The next query does that. It filters the orders before the join. With the conditions in `ON`, a `FULL JOIN` would also keep the cancelled orders and those from other months.
# MAGIC
# MAGIC The solution in PySpark is under Checkpoint 1.

# COMMAND ----------

display(spark.sql(f"""
    WITH march_orders AS (
        SELECT customer_id, amount
        FROM {CATALOG}.{SCHEMA}.orders
        WHERE status <> 'cancelled'
            AND order_date >= '2026-03-01'
            AND order_date < '2026-04-01'
    )
    SELECT COALESCE(c.region, 'no known region') AS region, COALESCE(SUM(o.amount), 0) AS revenue
    FROM {CATALOG}.{SCHEMA}.customers c
    FULL JOIN march_orders o ON o.customer_id = c.customer_id
    GROUP BY COALESCE(c.region, 'no known region')
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Sales per region, the other language
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Go through your first query line by line. Each line has a partner in the other language.
# MAGIC 2. In PySpark you can filter the orders before the join. Then you need no filter after it.
# MAGIC 3. `.filter(...)` on the orders, `.join(..., "left")` from the customers, `.groupBy("region")`, `F.sum`, and `F.coalesce` with `F.lit(0)`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `.filter(...)` on status or date after the left join. East is gone, as with `WHERE` in SQL.
# MAGIC - `&` without brackets around each condition. Python applies `&` before it compares, and you get an error.

# COMMAND ----------

# EXERCISE_KEY: round1_cp1
from pyspark.sql import functions as F

customers = spark.table(f"{CATALOG}.{SCHEMA}.customers")
march_orders = spark.table(f"{CATALOG}.{SCHEMA}.orders").filter(
    (F.col("status") != "cancelled")
    & (F.col("order_date") >= "2026-03-01")
    & (F.col("order_date") < "2026-04-01")
)
sales = (
    customers.join(march_orders, "customer_id", "left")
    .groupBy("region")
    .agg(F.coalesce(F.sum("amount"), F.lit(0)).alias("revenue"))
)
sales.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.sales_per_region_again")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Sales per region, another number
# MAGIC
# MAGIC **What is behind it**: the four regions add up to 860, and finance has 960. Two orders make up the missing 100. `O9` (60) has no customer. `O10` (40) has the customer `C9`, who isn't in `customers`. Finance counts every sale, so both are in its number. You can leave them out or show them in a row of their own, as long as you tell the interviewer about the 100.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Finance never looks at regions, but you do. What does an order need to end up in one of your four regions?
# MAGIC 2. An order can fail to find its region in two ways.
# MAGIC 3. `LEFT ANTI JOIN` keeps the orders that find no customer. Filter on the same status and dates as before.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Looking only for `customer_id IS NULL`. That finds `O9`, and 40 is still missing.
# MAGIC - `customer_id NOT IN (SELECT customer_id FROM customers)`. That finds only `O10`. The customer of `O9` is empty, so the comparison is neither true nor false, and the filter drops the order.

# COMMAND ----------

# EXERCISE_KEY: round1_cp2
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.sales_gap AS
    SELECT o.order_id
    FROM {CATALOG}.{SCHEMA}.orders o
    LEFT ANTI JOIN {CATALOG}.{SCHEMA}.customers c
        ON o.customer_id = c.customer_id
    WHERE o.status <> 'cancelled'
        AND o.order_date >= '2026-03-01'
        AND o.order_date < '2026-04-01'
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Orders that are still open
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(2)`: only the latest change of each order.
# MAGIC 2. For each order, one row holds today's status and amount. Find that row first, and look at the status only after that. When two changes have the same time, you need a second column to sort by.
# MAGIC 3. `ROW_NUMBER()` per `order_id`, sorted by `updated_at` and then `change_id`, both descending. `QUALIFY` keeps number 1. Put that query into a `WITH`, then count and add up in the main query.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Filtering on placed and shipped first and then taking the newest row. A delivered order comes back with its last open status, and you get 7 orders.
# MAGIC - Counting rows. A row is a change, so you get 12 orders worth 1,270.
# MAGIC - Sorting by `updated_at` alone. `A2` was shipped and delivered at the same time, so it is open or closed by chance.
# MAGIC - Sorting by `change_id` alone. The "shipped" of `A6` arrived late, after "delivered", and has the higher number. `A6` counts as open, and you get 5 orders worth 540.

# COMMAND ----------

# EXERCISE_KEY: round1_ex2
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.open_orders_total AS
    WITH latest AS (
        SELECT order_id, status, amount
        FROM {CATALOG}.{SCHEMA}.order_changes
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, change_id DESC) = 1
    )
    SELECT COUNT(*) AS open_orders, COALESCE(SUM(amount), 0) AS open_value
    FROM latest
    WHERE status IN ('placed', 'shipped')
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The same in PySpark:

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

newest_first = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("change_id").desc())
latest = (
    spark.table(f"{CATALOG}.{SCHEMA}.order_changes")
    .withColumn("position", F.row_number().over(newest_first))
    .filter("position = 1")
)
open_orders = latest.filter(F.col("status").isin("placed", "shipped")).agg(
    F.count("*").alias("open_orders"),
    F.coalesce(F.sum("amount"), F.lit(0)).alias("open_value"),
)
open_orders.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.open_orders_total")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Open orders at the end of last Friday
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Imagine you run your query when Friday ends. Which rows does the table have then?
# MAGIC 2. Take out everything that came later before you look for the newest change.
# MAGIC 3. One line is new: `WHERE updated_at < '2026-05-02'`, in the query that picks the latest change. In PySpark it is a `.filter(...)` before `row_number`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Picking the newest change first and filtering on the date after that. You get 1 order worth 100: `A2` and `A6` were open on Friday, but their newest change came later, so the filter drops them.
# MAGIC - `updated_at <= '2026-05-01'`. A date without a time is midnight, the start of that day. All of Friday is missing, and you get 1 order worth 60.
# MAGIC - Counting every change up to Friday. `A1` was placed and shipped on that day, so it counts twice: 4 orders worth 340.
# MAGIC - Taking only the changes made on 1 May. `A6` was placed the day before and was still open, so you get 2 orders worth 180.

# COMMAND ----------

# EXERCISE_KEY: round1_cp3
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.open_orders_on_friday AS
    WITH latest AS (
        SELECT order_id, status, amount
        FROM {CATALOG}.{SCHEMA}.order_changes
        WHERE updated_at < '2026-05-02'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, change_id DESC) = 1
    )
    SELECT COUNT(*) AS open_orders, COALESCE(SUM(amount), 0) AS open_value
    FROM latest
    WHERE status IN ('placed', 'shipped')
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Open orders, another number
# MAGIC
# MAGIC **What is behind it**: finance counts every order that was open at some time. `A2`, `A4` and `A6` were open once and are closed by now. You are right, because the question was which orders are *still* open.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. All 7 orders of the table are in finance's number. Which of them are not in yours?
# MAGIC 2. Write finance's list, then take your open orders out of it.
# MAGIC 3. Finance's list is every `order_id` with a placed or shipped change. `EXCEPT` removes the ones whose latest status is open.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Looking only for delivered orders. That finds `A2` and `A6`. `A4` was cancelled.

# COMMAND ----------

# EXERCISE_KEY: round1_cp4
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.open_orders_gap AS
    WITH latest AS (
        SELECT order_id, status
        FROM {CATALOG}.{SCHEMA}.order_changes
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, change_id DESC) = 1
    )
    SELECT order_id
    FROM {CATALOG}.{SCHEMA}.order_changes
    WHERE status IN ('placed', 'shipped')
    EXCEPT
    SELECT order_id
    FROM latest
    WHERE status IN ('placed', 'shipped')
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: The mailing list for tomorrow
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(3)`: the cleaned email next to the raw one.
# MAGIC 2. The order of the steps decides the result: clean the email, remove the empty ones, find the sign-up that counts, and only then look at whether that person wants mail.
# MAGIC 3. `F.lower(F.trim("email"))`, then `F.row_number()` per email, sorted by `signed_up_at` and then `signup_id`, both descending. Keep number 1 of each email, and from those only the rows where `wants_mail` is true.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Keeping only the "yes" rows first. It looks tidy, but Ana's and Finn's later "no" is gone, and both get the mail: 6 people.
# MAGIC - `.dropDuplicates(["email"])`. It keeps any one of the rows, so you can't say which sign-up counted.
# MAGIC - Sorting by `signup_id` alone. Ana's older "yes" has a higher number than her "no", so she gets the mail.
# MAGIC - Removing only `NULL` emails. The empty email and the one with only spaces stay, and your list has a person without an address.

# COMMAND ----------

# EXERCISE_KEY: round1_ex3
from pyspark.sql import Window
from pyspark.sql import functions as F

newest_first = Window.partitionBy("email").orderBy(F.col("signed_up_at").desc(), F.col("signup_id").desc())
mailing_list = (
    spark.table(f"{CATALOG}.{SCHEMA}.signups")
    .withColumn("email", F.lower(F.trim("email")))
    .filter(F.col("email") != "")  # drops NULL too: a comparison with NULL is never true
    .withColumn("position", F.row_number().over(newest_first))
    .filter((F.col("position") == 1) & F.col("wants_mail"))
    .select("email", "signup_id")
)
mailing_list.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.mailing_list")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: The mailing list, another number
# MAGIC
# MAGIC **What is behind it**: the mail tool looks at each sign-up alone and keeps every one with a "yes" and an address. So it has three sign-ups that your list doesn't:
# MAGIC - Sign-up 3 is an older one from Ben. The tool reads `ben@mail.com` and `BEN@mail.com` as two people.
# MAGIC - Sign-ups 2 (Ana) and 12 (Finn) are from people who said no in another sign-up. The tool doesn't see that "no".
# MAGIC
# MAGIC You are right, and the tool would write to two people who don't want the mail.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The tool looks at each sign-up alone. What does it miss about the person behind it?
# MAGIC 2. Rebuild the 7 contacts first. Then take your own sign-ups out.
# MAGIC 3. Keep the sign-ups with `wants_mail` and an address that isn't empty. A `left_anti` join on `signup_id` with your list leaves the gap.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Comparing the emails instead of the sign-ups. That finds 2 and 12, but not 3, because Ben is on both lists.

# COMMAND ----------

# EXERCISE_KEY: round1_cp5
from pyspark.sql import functions as F

contacts = spark.table(f"{CATALOG}.{SCHEMA}.signups").filter(F.col("wants_mail") & (F.trim("email") != ""))
gap = contacts.join(spark.table(f"{CATALOG}.{SCHEMA}.mailing_list"), "signup_id", "left_anti").select("signup_id")
gap.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.mailing_list_gap")
