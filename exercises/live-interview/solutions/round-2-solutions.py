# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 2: lost customers, categories and store totals - Solutions
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5
# MAGIC
# MAGIC Try each task first. Then read the hints, the common mistakes and the solution, in that order. In Checkpoints 1, 2 and 5 start at the hints, because "What is behind it" gives the reason away. If you ran `hint(...)` in the round, you already know Hint 1 of that exercise.
# MAGIC
# MAGIC Want to run a cell here? First run the round's two set-up cells, so the tables exist. Then run the next cell, because the other cells use the names it sets. A solution cell replaces the result you saved in the round.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_2"
BASE_SCHEMA = "live_interview"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Customers who don't buy from us any more
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(1)`: first write a query for only the customers who did buy since 1 April.
# MAGIC 2. Everybody in `customers` can be lost, even somebody without a single order. So start there, put the orders that count next to each customer, and look at the last date.
# MAGIC 3. `LEFT JOIN` from the customers to the orders, with the status in the `ON` part. Then `MAX(order_date)` per customer, and `HAVING` keeps the ones whose last date is before 1 April or empty.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Starting from `orders`. `C4` and `C5` never bought, so they aren't in that table, and you get 3 customers.
# MAGIC - `customer_id NOT IN` the customers who bought since April. Order `O9` has no customer, so the list is empty, without an error. The last cell of this exercise shows it.
# MAGIC - Counting the cancelled order `O4`. `C3` looks like somebody who bought in May, and you get 4 customers.
# MAGIC - Checking only the date in `HAVING`. An empty date is not before 1 April, so `C4` and `C5` are gone again.
# MAGIC - `<= '2026-04-01'` instead of `<`. `C6` bought on that day and lands on the list, which makes 6 customers.
# MAGIC - Taking the date of the order with the highest number. `C2` shows 2 November 2025, because `O3` has the higher number but the earlier date.

# COMMAND ----------

# EXERCISE_KEY: round2_ex1
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.lost_customers AS
    SELECT c.customer_id, MAX(o.order_date) AS last_order_date
    FROM {CATALOG}.{SCHEMA}.customers c
    LEFT JOIN {CATALOG}.{SCHEMA}.orders o
        ON o.customer_id = c.customer_id
        AND o.status <> 'cancelled'
    GROUP BY c.customer_id
    HAVING MAX(o.order_date) < '2026-04-01' OR MAX(o.order_date) IS NULL
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The same in PySpark:

# COMMAND ----------

from pyspark.sql import functions as F

customers = spark.table(f"{CATALOG}.{SCHEMA}.customers")
orders = spark.table(f"{CATALOG}.{SCHEMA}.orders").filter(F.col("status") != "cancelled")
lost = (
    customers.join(orders, "customer_id", "left")
    .groupBy("customer_id")
    .agg(F.max("order_date").alias("last_order_date"))
    .filter((F.col("last_order_date") < "2026-04-01") | F.col("last_order_date").isNull())
)
lost.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.lost_customers")

# COMMAND ----------
# MAGIC %md
# MAGIC The next cell shows the trap from the first follow-up. The first result is empty: `NOT IN` compares each customer with the empty `customer_id` of `O9`, and that comparison is neither true nor false.
# MAGIC
# MAGIC The second result has all 5 lost customers, because `NOT EXISTS` only asks whether a matching order is there.

# COMMAND ----------

display(spark.sql(f"""
    SELECT customer_id
    FROM {CATALOG}.{SCHEMA}.customers
    WHERE customer_id NOT IN (
        SELECT customer_id
        FROM {CATALOG}.{SCHEMA}.orders
        WHERE status <> 'cancelled' AND order_date >= '2026-04-01'
    )
"""))
display(spark.sql(f"""
    SELECT c.customer_id
    FROM {CATALOG}.{SCHEMA}.customers c
    WHERE NOT EXISTS (
        SELECT 1
        FROM {CATALOG}.{SCHEMA}.orders o
        WHERE o.customer_id = c.customer_id
            AND o.status <> 'cancelled'
            AND o.order_date >= '2026-04-01'
    )
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Lost customers, another number
# MAGIC
# MAGIC **What is behind it**: finance starts from the orders and looks for customers whose last order is from before April. `C4` and `C5` never bought, so they can't come up there. That leaves `C2`, `C3` and `C7`.
# MAGIC
# MAGIC You are right, because sales wants the people who never bought too. But winning somebody back is a different conversation from a first sale. So send one list with the last order date and let sales split it.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Which two of your customers can finance not see, and what do they have in common?
# MAGIC 2. The date and the rule about cancelled orders are the same as yours. Only the table finance starts from is different.
# MAGIC 3. `MAX(order_date)` per `customer_id` from `orders` alone, without the cancelled orders. `HAVING` keeps the ones before 1 April.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Counting the cancelled order here. `C3` drops out, and 2 customers are left.
# MAGIC - Filtering for orders before April in `WHERE`. Then `C8` is on the list too, although that customer bought in June.

# COMMAND ----------

# EXERCISE_KEY: round2_cp1
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.finance_lost_customers AS
    SELECT customer_id
    FROM {CATALOG}.{SCHEMA}.orders
    WHERE status <> 'cancelled'
    GROUP BY customer_id
    HAVING MAX(order_date) < '2026-04-01'
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Revenue per product category
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(2)`: one row per order line, with its amount and its category.
# MAGIC 2. Two tables are enough. The lines know the product and what was paid, `products` knows the category. The order total can't be split by product.
# MAGIC 3. `.join(products, "product_id", "left")`, `.groupBy(...)` and `F.sum(F.col("quantity") * F.col("unit_price"))`. `F.coalesce` with `F.lit(...)` gives the product without a category a label.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - Joining `order_totals` to the lines and adding up `order_total`. An order with two lines counts twice, and you get 1,358 instead of 734.
# MAGIC - Dropping the rows without a category and not saying so. 24 is missing, and nobody knows why the total is 710.
# MAGIC - Adding up `unit_price` alone. Home shows 150, because two pieces of `P1` count as one.

# COMMAND ----------

# EXERCISE_KEY: round2_ex2
# Your decision: the product without a category gets a row of its own, so nothing is left out
from pyspark.sql import functions as F

left_out = 0

order_lines = spark.table(f"{CATALOG}.{SCHEMA}.order_lines")
products = spark.table(f"{CATALOG}.{SCHEMA}.products")
revenue = (
    order_lines.join(products, "product_id", "left")
    .groupBy(F.coalesce("category", F.lit("no category")).alias("category"))
    .agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue"))
)
revenue.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.revenue_per_category")

# COMMAND ----------
# MAGIC %md
# MAGIC The query above gives the product without a category a row of its own. Leaving it out of the table is just as good, as long as you tell the interviewer about its 24 and write that amount into `left_out`. The next cell shows both parts and saves nothing.

# COMMAND ----------

lines_with_category = order_lines.join(products, "product_id", "left").withColumn("amount", F.col("quantity") * F.col("unit_price"))
display(lines_with_category.filter(F.col("category").isNotNull()).groupBy("category").agg(F.sum("amount").alias("revenue")))
display(lines_with_category.filter(F.col("category").isNull()).agg(F.sum("amount").alias("left_out")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Revenue per category, another number
# MAGIC
# MAGIC **What is behind it**: your products add up to 734. Finance has 809, the sum of the order totals. The gap has two parts:
# MAGIC - Shipping, 25 in all: 10 in `O1`, 10 in `O3` and 5 in `O4`.
# MAGIC - A gift card, 50: `O5` has a total but no lines.
# MAGIC
# MAGIC Both numbers are right. Finance counts all the money that came in, and you count what was paid for products. Say that, and tell the interviewer about the 25 and the 50.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Which column adds up to 809?
# MAGIC 2. Compare order by order: what finance has for an order, and what its lines add up to. One order has nothing to compare with.
# MAGIC 3. Add up the lines per `order_id` first. Then a `left` join from `order_totals`, `F.coalesce` with `F.lit(0)`, and keep the orders where the difference isn't 0.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - An inner join. `O5` has no lines, so it disappears, and 50 is missing from your gap.
# MAGIC - Leaving out `F.coalesce`. The gap of `O5` is empty, and the filter drops the row.
# MAGIC - Joining the lines without adding them up first. You compare a whole order with one of its lines.

# COMMAND ----------

# EXERCISE_KEY: round2_cp2
from pyspark.sql import functions as F

order_totals = spark.table(f"{CATALOG}.{SCHEMA}.order_totals")
paid_for_products = (
    spark.table(f"{CATALOG}.{SCHEMA}.order_lines")
    .groupBy("order_id")
    .agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("products"))
)
gap = (
    order_totals.join(paid_for_products, "order_id", "left")
    .withColumn("gap", F.col("order_total") - F.coalesce("products", F.lit(0)))
    .filter(F.col("gap") != 0)
    .select("order_id", "gap")
)
gap.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.revenue_gap")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Revenue per category, one more line
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. An order has one shipping amount, however many lines it has.
# MAGIC 2. Bring the lines down to one row per order before you compare them with the order total. Which join leaves out an order without lines?
# MAGIC 3. An inner join of `order_totals` with the sum per order, then `F.sum` of the difference. `.unionByName(...)` puts the new row under your categories.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - A left join, as in Checkpoint 2. The gift card counts as shipping, and the row shows 75.
# MAGIC - Subtracting each line on its own from the whole order total. An order with two lines counts twice, and you get 624.

# COMMAND ----------

# EXERCISE_KEY: round2_cp3
from pyspark.sql import functions as F

amount = F.col("quantity") * F.col("unit_price")
order_lines = spark.table(f"{CATALOG}.{SCHEMA}.order_lines")
products = spark.table(f"{CATALOG}.{SCHEMA}.products")

revenue = (
    order_lines.join(products, "product_id", "left")
    .groupBy(F.coalesce("category", F.lit("no category")).alias("category"))
    .agg(F.sum(amount).alias("revenue"))
)
paid_for_products = order_lines.groupBy("order_id").agg(F.sum(amount).alias("products"))
shipping = (
    spark.table(f"{CATALOG}.{SCHEMA}.order_totals")
    .join(paid_for_products, "order_id")  # inner: the gift card has no lines
    .agg(F.sum(F.col("order_total") - F.col("products")).alias("revenue"))
    .withColumn("category", F.lit("shipping"))
)
with_shipping = revenue.unionByName(shipping)
with_shipping.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.revenue_with_shipping")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: Customers and average order per store, with a total
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. The one from `hint(3)`: the store lines first, then the company line as a query of its own.
# MAGIC 2. Both queries read the orders, because you can't make the company line from the store lines. Name the orders without a store `online` before you count anything.
# MAGIC 3. `COUNT(DISTINCT customer_id)` and `AVG(amount)`. Two queries with `UNION ALL` work. Shorter: `COALESCE(store_id, 'online')` in a first query, then `GROUP BY ROLLUP(...)`, which adds the company line with an empty store.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `ROLLUP(store_id)` with `COALESCE(store_id, 'all stores')`, without naming the online orders first. The online orders and the company line both have an empty store, so you get two rows called `all stores`.
# MAGIC - Taking the online orders out. The company line shows 4 customers and 56.67.
# MAGIC - `COUNT(customer_id)`. That counts orders: `S1` shows 4 customers, because `C1` bought there twice.
# MAGIC - Making the company line from the store lines. The customers add up to 9, and `C1` alone is counted three times.

# COMMAND ----------

# EXERCISE_KEY: round2_ex3
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.customers_per_store AS
    WITH named_orders AS (
        SELECT COALESCE(store_id, 'online') AS place, customer_id, amount
        FROM {CATALOG}.{SCHEMA}.store_orders
    )
    SELECT
        COALESCE(place, 'all stores') AS store,
        COUNT(DISTINCT customer_id) AS customers,
        AVG(amount) AS avg_order
    FROM named_orders
    GROUP BY ROLLUP(place)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC The solution in PySpark is under Checkpoint 4.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Customers per store, the other language
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Go through your first query line by line. Each line has a partner in the other language.
# MAGIC 2. In PySpark, name the online orders in a column of their own first. Then group by that column.
# MAGIC 3. `.withColumn(...)` with `F.coalesce`, then `.rollup("place")` instead of `.groupBy(...)`, with `F.count_distinct` and `F.avg`.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `F.count("customer_id")`. It counts orders, not customers.
# MAGIC - `.fillna("online")` after `.rollup(...)`. The company line gets the name `online` too.

# COMMAND ----------

# EXERCISE_KEY: round2_cp4
from pyspark.sql import functions as F

per_store = (
    spark.table(f"{CATALOG}.{SCHEMA}.store_orders")
    .withColumn("place", F.coalesce("store_id", F.lit("online")))
    .rollup("place")
    .agg(F.count_distinct("customer_id").alias("customers"), F.avg("amount").alias("avg_order"))
    .select(F.coalesce("place", F.lit("all stores")).alias("store"), "customers", "avg_order")
)
per_store.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA}.customers_per_store_again")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Customers per store, another number
# MAGIC
# MAGIC **What is behind it**: finance added up the lines of `S1`, `S2` and `online`: 3 + 2 + 4 = 9 customers. `C1` is in all three lines, `C2` and `C4` in two, so 4 of the 9 are people counted again. Finance's 55.00 is the average of 25, 120 and 20, as if each line had the same number of orders.
# MAGIC
# MAGIC You are right: 5 customers and 42.00. You can add up money and numbers of orders, but not averages or counts of distinct customers. For an average, keep the sum and the count. For customers, count again from the orders.
# MAGIC
# MAGIC **Hints**:
# MAGIC 1. Which of your lines add up to 9?
# MAGIC 2. A customer in more than one line is counted more than once. Online is a line too.
# MAGIC 3. `COUNT(DISTINCT ...)` of the store per customer, with the online orders named first. `HAVING` keeps the customers with more than one.
# MAGIC
# MAGIC **Common mistakes**:
# MAGIC - `COUNT(DISTINCT store_id)` without a name for the online orders. An empty store isn't counted, so only `C1` is found, with 2 places.
# MAGIC - `COUNT(*)`. That counts orders, not places: `C1` bought twice in `S1` and shows 4.

# COMMAND ----------

# EXERCISE_KEY: round2_cp5
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.customers_gap AS
    SELECT customer_id, COUNT(DISTINCT COALESCE(store_id, 'online')) AS places
    FROM {CATALOG}.{SCHEMA}.store_orders
    GROUP BY customer_id
    HAVING COUNT(DISTINCT COALESCE(store_id, 'online')) > 1
""")
