# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 3: best products, daily sales and gold customers - Solutions
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5
# MAGIC
# MAGIC Here are more hints, the solutions and the common mistakes. Try each task before you read on. If you ran `hint(1)`, `hint(2)` or `hint(3)` in the round, you already know Hint 1 of that exercise.
# MAGIC
# MAGIC Want to run a cell here? First run the two set-up cells in the round once, so the tables exist. Then run the next cell. A solution replaces the table you saved, such as `best_products`.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_3"
BASE_SCHEMA = "live_interview"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: The two best products in each category
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(1)`: one row per product, with its revenue.
# MAGIC 2. Every category gets a ranking of its own, by that revenue. Two products with the same revenue have to get the same place.
# MAGIC 3. Write a first query with `SUM(quantity * unit_price)` per product. Then use `RANK()` per `category`, sorted by revenue descending, and keep places 1 and 2 with `QUALIFY`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `ROW_NUMBER()` instead of `RANK()`. `P2` and `P3` share second place in Home with 250 each. `ROW_NUMBER` gives at most two rows per category, so one of them is dropped and you get 5 rows.
# MAGIC - Ranking the sales before adding them up. `P1` keeps one of its two sales, 228 of 400, and `P2` is gone.
# MAGIC - Ranking by pieces. `P4` sold 30 pieces for 90 dollars and wins Home.
# MAGIC - `SUM(quantity) * MAX(unit_price)`. `P1` was sold at two prices, so it shows 430 instead of 400. Multiply in each row first, then add up.

# COMMAND ----------

# EXERCISE_KEY: round3_ex1
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.best_products AS
    WITH product_revenue AS (
        SELECT p.category, p.product_id, SUM(s.quantity * s.unit_price) AS revenue
        FROM {CATALOG}.{SCHEMA}.sales s
        JOIN {CATALOG}.{SCHEMA}.products p ON p.product_id = s.product_id
        GROUP BY p.category, p.product_id
    )
    SELECT category, product_id, revenue
    FROM product_revenue
    QUALIFY RANK() OVER (PARTITION BY category ORDER BY revenue DESC) <= 2
""")

# COMMAND ----------
# MAGIC %md
# MAGIC `DENSE_RANK()` gives the same 6 rows, so it is just as right here. The two differ when products share *first* place. With two in first place, `RANK` gives the next product place 3, so you get only those two. `DENSE_RANK` gives it place 2, so you get that product too. That is what follow-up 2 asks about.
# MAGIC
# MAGIC The solution in PySpark is under Checkpoint 1.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: The two best products, the other language
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Go through your first query line by line. Each line has a partner in the other language.
# MAGIC 2. PySpark has no `QUALIFY`. Put the place into a column of its own, filter on it and leave it out of the result.
# MAGIC 3. Start with `.groupBy("category", "product_id")` and `F.sum(F.col("quantity") * F.col("unit_price"))`, then use `F.rank().over(...)` with `Window.partitionBy("category")`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `.orderBy("revenue")` in the window. It sorts from low to high, so you get the two worst products. Write `F.col("revenue").desc()`.
# MAGIC - Leaving the place in the result. The interviewer asked for three columns.

# COMMAND ----------

# EXERCISE_KEY: round3_cp1
from pyspark.sql import Window
from pyspark.sql import functions as F

best_first = Window.partitionBy("category").orderBy(F.col("revenue").desc())
best_products = (
    spark.table(f"{CATALOG}.{SCHEMA}.sales")
    .join(spark.table(f"{CATALOG}.{SCHEMA}.products"), "product_id")
    .groupBy("category", "product_id")
    .agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue"))
    .withColumn("place", F.rank().over(best_first))
    .filter("place <= 2")
    .select("category", "product_id", "revenue")
)
best_products.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.best_products_again")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: The two best products, another number
# MAGIC
# MAGIC **What is behind it**: finance multiplies the pieces by today's list price. `P6` was sold for 60 instead of 110, so finance has 550 and you have 300. That puts it before `P5` with 500, and `P7` drops off their list.
# MAGIC
# MAGIC `P1` differs too: 6 pieces were sold for 38 instead of 43, which makes a difference of 30. It stays first in Home either way.
# MAGIC
# MAGIC You are right, because the interviewer asked for the money paid.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Finance has 550 for `P6`, which sold 5 pieces. How much did finance count for each piece?
# MAGIC 2. Work out finance's revenue for every product, not only for the ones on your list.
# MAGIC 3. The difference in one row of `sales` is `quantity * (list_price - unit_price)`. Add it up per product and keep the products where it isn't 0.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Looking only at your own list. That finds `P1` but misses `P6`, the one finance puts first.
# MAGIC - Leaving out the quantity. `P6` differs by 50 per piece, but by 250 for all 5 pieces.

# COMMAND ----------

# EXERCISE_KEY: round3_cp2
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.best_products_gap AS
    SELECT s.product_id, SUM(s.quantity * (p.list_price - s.unit_price)) AS difference
    FROM {CATALOG}.{SCHEMA}.sales s
    JOIN {CATALOG}.{SCHEMA}.products p ON p.product_id = s.product_id
    GROUP BY s.product_id
    HAVING SUM(s.quantity * (p.list_price - s.unit_price)) <> 0
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Daily sales compared with the day before
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(2)`: a list of the ten days, without sales.
# MAGIC 2. The orders can't give you a day on which nobody ordered. So the days come first, the sales are added to them, and only then does each day look at the one before.
# MAGIC 3. `explode(sequence(...))` makes one row per day. `LEFT JOIN` the orders to it and use `SUM` per day with `COALESCE`. Then subtract `LAG(revenue)` from each day's revenue.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Grouping the orders alone. You get 7 rows, and `LAG` compares 4 May with 2 May. That shows -50, although 4 May is 150 better than 3 May.
# MAGIC - Comparing first and adding the empty days after that. You get 10 rows, but 4 May and 8 May still show -50.
# MAGIC - Leaving out `COALESCE`. 3 May then shows an empty value instead of 0. Its change and the change of 4 May are empty too.
# MAGIC - `LAG(revenue, 1, 0)`. 1 May looks like a gain of 150.

# COMMAND ----------

# EXERCISE_KEY: round3_ex2
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.daily_sales AS
    WITH days AS (
        SELECT day FROM explode(sequence(DATE '2026-05-01', DATE '2026-05-10')) AS t(day)
    ),
    sales_per_day AS (
        SELECT d.day, COALESCE(SUM(o.amount), 0) AS revenue
        FROM days d
        LEFT JOIN {CATALOG}.{SCHEMA}.orders o ON o.order_date = d.day
        GROUP BY d.day
    )
    SELECT day, revenue, revenue - LAG(revenue) OVER (ORDER BY day) AS change
    FROM sales_per_day
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The same in PySpark:

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

first_day, last_day = F.to_date(F.lit("2026-05-01")), F.to_date(F.lit("2026-05-10"))
days = spark.range(1).select(F.explode(F.sequence(first_day, last_day)).alias("day"))
orders = spark.table(f"{CATALOG}.{SCHEMA}.orders").withColumnRenamed("order_date", "day")
daily_sales = (
    days.join(orders, "day", "left")
    .groupBy("day")
    .agg(F.coalesce(F.sum("amount"), F.lit(0)).alias("revenue"))
    .withColumn("change", F.col("revenue") - F.lag("revenue").over(Window.orderBy("day")))
)
daily_sales.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.daily_sales")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Daily sales, another number
# MAGIC
# MAGIC **What is behind it**: both divide the same 1,400 dollars. Finance divides by the 7 days that had orders and gets 200. You divide by all 10 days and get 140. Both are right. To say what a day with orders brings in, take 200. To plan the month, take 140. Give the column a name that says which days count.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Work out the average day from your own table first. The total is the same for both of you, so what is different?
# MAGIC 2. Ask yourself which days finance can see when it looks only at the orders.
# MAGIC 3. Finance: `SUM(amount) / COUNT(DISTINCT order_date)` on `orders`. Yours: `AVG(revenue)` on `daily_sales`. `UNION ALL` puts the two rows together.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `AVG(amount)` on `orders`. That gives 155.56, the average order. It isn't the average day, because 1 May and 5 May have two orders each.

# COMMAND ----------

# EXERCISE_KEY: round3_cp3
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.daily_sales_gap AS
    SELECT SUM(amount) / COUNT(DISTINCT order_date) AS average_day, COUNT(DISTINCT order_date) AS days
    FROM {CATALOG}.{SCHEMA}.orders
    UNION ALL
    SELECT AVG(revenue) AS average_day, COUNT(*) AS days
    FROM {CATALOG}.{SCHEMA}.daily_sales
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: The day each customer reached gold status
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(3)`: one row per customer and day, with payments and refunds added up.
# MAGIC 2. Add those day totals up from the first day on, for each customer alone. That is the balance at the end of each day. Several days can have 500 or more, and you want the first one.
# MAGIC 3. Get the day with `F.to_date("paid_at")` and use `F.sum("amount")` per customer and day. Then use `F.sum("amount")` again, over a window per customer, sorted by day. Keep the days with 500 or more, and take `F.min("day")` per customer.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Adding up payment by payment. `C3` has 550 on 6 May at 10:00 and gets 100 back at 15:00, so 6 May comes out instead of 9 May.
# MAGIC - Sorting by `payment_id`. The first payment of `C3` has a higher number than three later ones, so 4 May comes out instead of 9 May.
# MAGIC - `> 500`. `C1` and `C2` land on exactly 500 and are missing.
# MAGIC - Leaving out `F.min` at the end. `C3` and `C5` each have 500 or more at the end of two days, so they are on the list twice.

# COMMAND ----------

# EXERCISE_KEY: round3_ex3
from pyspark.sql import Window
from pyspark.sql import functions as F

daily = (
    spark.table(f"{CATALOG}.{SCHEMA}.payments")
    .groupBy("customer_id", F.to_date("paid_at").alias("day"))
    .agg(F.sum("amount").alias("amount"))
)
by_day = Window.partitionBy("customer_id").orderBy("day")
balances = daily.withColumn("balance", F.sum("amount").over(by_day))
gold_customers = balances.filter("balance >= 500").groupBy("customer_id").agg(F.min("day").alias("gold_since"))
gold_customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_customers")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Gold customers, below 500 again
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. You already have the balance at the end of each day. Which of those days can count for a customer?
# MAGIC 2. Put `gold_since` next to each balance. Then keep only the days after it.
# MAGIC 3. Join the balances with the gold customers, filter on `day > gold_since` and `balance < 500`, and take `F.min("day")`. A left join from the gold customers keeps the ones without such a day.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Forgetting "after that". `C1`, `C2` and `C3` start below 500, so they get a day before they had gold.
# MAGIC - `<= 500`. `C3` falls to exactly 500 on 12 May, and that is still enough.
# MAGIC - Leaving out `F.min`. `C5` is below 500 at the end of two days, 10 and 11 May, so it is on the list twice.
# MAGIC - An inner join at the end. `C1` and `C3` never fell below 500 again, so they are missing.

# COMMAND ----------

# EXERCISE_KEY: round3_cp4
from pyspark.sql import Window
from pyspark.sql import functions as F

daily = (
    spark.table(f"{CATALOG}.{SCHEMA}.payments")
    .groupBy("customer_id", F.to_date("paid_at").alias("day"))
    .agg(F.sum("amount").alias("amount"))
)
by_day = Window.partitionBy("customer_id").orderBy("day")
balances = daily.withColumn("balance", F.sum("amount").over(by_day))
gold_customers = balances.filter("balance >= 500").groupBy("customer_id").agg(F.min("day").alias("gold_since"))
below = (
    balances.join(gold_customers, "customer_id")
    .filter((F.col("day") > F.col("gold_since")) & (F.col("balance") < 500))
    .groupBy("customer_id")
    .agg(F.min("day").alias("below_again"))
)
gold_customers_below = gold_customers.join(below, "customer_id", "left")
gold_customers_below.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_customers_below")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Gold customers, another number
# MAGIC
# MAGIC **What is behind it**: finance looks at today's balance. `C2` reached 500 on 5 May and got 200 back on 20 May, so the balance is 300 now. You are right, because gold stays.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Four customers are on your list and three on finance's. How would you count if you didn't look at the days?
# MAGIC 2. Work out one balance per customer, with all payments and refunds. Who is on your list and has less than 500?
# MAGIC 3. Use `F.sum("amount")` per customer. A `left_semi` join with your `gold_customers` keeps only the customers on your list. Then filter on `balance < 500`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Taking every customer below 500. That includes `C4`, who never reached gold and isn't on your list either.
# MAGIC - Handing in the 500 from the day `C2` got gold. With that balance finance would count `C2` too.

# COMMAND ----------

# EXERCISE_KEY: round3_cp5
from pyspark.sql import functions as F

balance_today = spark.table(f"{CATALOG}.{SCHEMA}.payments").groupBy("customer_id").agg(F.sum("amount").alias("balance"))
gap = balance_today.join(spark.table(f"{CATALOG}.{SCHEMA}.gold_customers"), "customer_id", "left_semi").filter("balance < 500")
gap.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.gold_customers_gap")
