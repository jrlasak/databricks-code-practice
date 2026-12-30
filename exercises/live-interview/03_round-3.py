# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 3: best products, daily sales and gold customers
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5 | **Total Time**: about 80 min with reading and set-up, without the checkpoints
# MAGIC
# MAGIC You get three questions the way an interviewer asks them: short, with something missing. You ask about what's missing, write the query against a clock and answer follow-ups. Each task ends with an extra: another team has a different number, and you find out why.
# MAGIC
# MAGIC **Run the two set-up cells below, then start with any task.** The five checkpoints are optional: three are the extras, two rework a query you've already written. `README.md` in this folder says which tasks and rounds fit you.
# MAGIC
# MAGIC **Solutions**: `solutions/round-3-solutions.py` has more hints, the solutions and the common mistakes.
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_3`):
# MAGIC - `products` and `sales` (Exercise 1)
# MAGIC - `orders` (Exercise 2)
# MAGIC - `payments` (Exercise 3)

# COMMAND ----------

# MAGIC %run ./00_Setup

# COMMAND ----------

# MAGIC %run ./setup/round-3-setup

# COMMAND ----------
# MAGIC %md
# MAGIC `products`, `sales`, `orders` and `payments` are now in `db_code.live_interview_round_3`.
# MAGIC
# MAGIC ## How a task runs
# MAGIC All three exercises go through the same steps:
# MAGIC
# MAGIC 1. **Read the question and look at the rows.** Say aloud what you will deliver and what you'd ask. Write both into the interviewer cell and run it to get the answers. The answers are fixed: they come out the same whatever you ask. So ask first, then read them.
# MAGIC 2. **Start a clock and write the query.** Say aloud what each step does. Then run the check.
# MAGIC 3. **See what each question is worth.** A cell shows the wrong number you get when you guess instead of asking.
# MAGIC 4. **Answer the follow-ups aloud**, then compare with a good answer. No check reads what you say or write there.
# MAGIC 5. **Extra: another team has a different number.** Find the rows behind the gap between their number and yours. That way you practise checking your own total. Interviewers rarely ask for this, so leave it out when you're short of time.
# MAGIC
# MAGIC **How asking back sounds.** The interviewer says: "Which products are we running out of?" You look at the rows and say:
# MAGIC
# MAGIC > "I'd give you one row per product, with what is left. The lamp has a stock of -2. I'd show that as 0, is that fine? And the desk is there twice, once per warehouse. I'd add the two up, or do you want them apart?"
# MAGIC
# MAGIC **Four first questions for every task:** What is one row? Which rows count? What about empty values? What should come out? Each time you ask, name the row that made you ask and suggest an answer.
# MAGIC
# MAGIC **Working in this notebook**
# MAGIC - Leave the setup notebook closed until you're done: it holds the interviewer's answers.
# MAGIC - Work cells are Python. SQL goes into `spark.sql("""...""")`. For plain SQL, add a cell of your own and put `%sql` in its first line.
# MAGIC - After a long break, run the two set-up cells again, then the check of the exercise you were in. The cells after the check need it to pass first. Your saved results are still there.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: The two best products in each category
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"Show me our two best products in each category."**
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_3`):
# MAGIC - `products`: `product_id`, `category`, `list_price` (the list price today)
# MAGIC - `sales`: `product_id`, `quantity`, `unit_price` (the price paid for one)
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver (what one row is, and which columns it has) and at least two questions. Write them into the cell after it and run it. It prints the interviewer's answers and the columns to hand in.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.products"))
display(spark.table(f"{CATALOG}.{SCHEMA}.sales"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(1, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_3.best_products`, with the columns the interviewer named. This is how you save it:
# MAGIC - SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_3.best_products AS <your query>`
# MAGIC - PySpark: `<your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.best_products")`
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(1)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round3_ex1
# TODO: Save the two best products of each category to best_products

# Your code here


# COMMAND ----------

# Check Exercise 1
result = spark.table(f"{CATALOG}.{SCHEMA}.best_products")
assert sorted(result.columns) == ["category", "product_id", "revenue"], f"The interviewer asked for the columns category, product_id and revenue. You have {result.columns}"

rows = [(row["category"], row["product_id"], row["revenue"]) for row in result.collect()]
products = [product for _, product, _ in rows]
paid = {"P1": 400, "P2": 250, "P3": 250, "P4": 90, "P5": 500, "P6": 300, "P7": 380, "P8": 120}
right = {("Home", "P1"), ("Home", "P2"), ("Home", "P3"), ("Office", "P5"), ("Office", "P7"), ("Garden", "P8")}
wrong = [f"{product} with {revenue}" for _, product, revenue in rows if revenue != paid.get(product)]

assert rows, "Your table is empty"
assert len(products) == len(set(products)), f"The interviewer wants one row per product. You have {products}"
assert not wrong, f"{wrong}: that is not the money paid for the product. Look again at what you multiply, and at whether every row of sales is in it"
assert not {"P4", "P6"} & set(products), f"{sorted({'P4', 'P6'} & set(products))} should not be on the list. Look again at what the interviewer means by best"
assert "P8" in products, "Garden is missing. Look again at what to do with a category that has only one product"
assert {"P2", "P3"} <= set(products), f"You have {products}, and a product from Home is missing. Look again at products that share a place"
assert {(category, product) for category, product, _ in rows} == right, f"A product is missing or has the wrong category. You have {[(category, product) for category, product, _ in rows]}"

passed("Exercise 1")
print("Exercise 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC For each question worth asking, the next cell shows the wrong number you get when you guess instead.

# COMMAND ----------

worth(1)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answer aloud first, in two or three sentences. Then write it into the next cell and run it to see a good one.
# MAGIC
# MAGIC 1. "What happens if you rank the sales first and add up after that?"
# MAGIC 2. "What if two products share first place?"
# MAGIC 3. "The list has to look the same every time we open it. What do you do?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(1, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: The two best products, the other language
# MAGIC **Difficulty**: Medium | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"Now the same in the other language."**
# MAGIC
# MAGIC You wrote SQL? Now write PySpark, or the other way round. The rules and the columns stay the same. Write the result to `db_code.live_interview_round_3.best_products_again`. The check reads only the table, so it can't tell which language you used.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round3_cp1
# TODO: Save the two best products of each category again, written in the other language, to best_products_again
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_3.best_products_again AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.best_products_again")

# Your code here


# COMMAND ----------

# Check Checkpoint 1
result = spark.table(f"{CATALOG}.{SCHEMA}.best_products_again")
assert sorted(result.columns) == ["category", "product_id", "revenue"], f"The columns stay the same: category, product_id and revenue. You have {result.columns}"

rows = [(row["category"], row["product_id"], row["revenue"]) for row in result.collect()]
products = [product for _, product, _ in rows]
paid = {"P1": 400, "P2": 250, "P3": 250, "P4": 90, "P5": 500, "P6": 300, "P7": 380, "P8": 120}
right = {("Home", "P1"), ("Home", "P2"), ("Home", "P3"), ("Office", "P5"), ("Office", "P7"), ("Garden", "P8")}
wrong = [f"{product} with {revenue}" for _, product, revenue in rows if revenue != paid.get(product)]

assert rows, "Your table is empty"
assert len(products) == len(set(products)), f"The interviewer wants one row per product. You have {products}"
assert not wrong, f"{wrong}: that is not the money paid for the product. Look again at what you multiply, and at whether every row of sales is in it"
assert not {"P4", "P6"} & set(products), f"{sorted({'P4', 'P6'} & set(products))} should not be on the list. Look again at what the interviewer means by best"
assert "P8" in products, "Garden is missing. Look again at what to do with a category that has only one product"
assert {"P2", "P3"} <= set(products), f"You have {products}, and a product from Home is missing. Look again at products that share a place"
assert {(category, product) for category, product, _ in rows} == right, f"A product is missing or has the wrong category. You have {[(category, product) for category, product, _ in rows]}"

passed("Checkpoint 1")
print("Checkpoint 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: The two best products, another number
# MAGIC **Extra.** Finance has its own list of the best products. Once Exercise 1 has passed, run the next cell. It shows their number for one product and which columns to hand in.
# MAGIC
# MAGIC Write every product where finance's revenue differs from yours to `db_code.live_interview_round_3.best_products_gap`, one row per product. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(1)

# COMMAND ----------

# EXERCISE_KEY: round3_cp2
# TODO: Save the rows behind the gap to best_products_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_3.best_products_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.best_products_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 2
result = spark.table(f"{CATALOG}.{SCHEMA}.best_products_gap")
assert sorted(result.columns) == ["difference", "product_id"], f"Hand in two columns, product_id and difference. You have {result.columns}"

rows = [(row["product_id"], row["difference"]) for row in result.collect()]
found = [product for product, _ in rows]
wrong = [product for product in found if product not in ("P1", "P6")]

assert found, "Your table is empty"
assert not wrong, f"{wrong}: not behind the gap. Finance has the same revenue for them as you"
assert len(found) == len(set(found)), f"One row per product. You have {found}"
assert len(found) == 2, f"{found} belongs there, but it isn't the only one. Compare finance's revenue with yours for every product"
assert dict(rows) == {"P1": 30, "P6": 250}, f"The products are right, but not every difference is. It is finance's revenue minus yours. You have {[(product, str(difference)) for product, difference in rows]}"

passed("Checkpoint 2")
print("Checkpoint 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Daily sales compared with the day before
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"Give me the sales for each day from 1 to 10 May, and whether we did better or worse than the day before."**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_3`), all orders are from 2026:
# MAGIC - `orders`: `order_id`, `order_date`, `amount`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.orders"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(2, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_3.daily_sales`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(2)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round3_ex2
# TODO: Save the sales of each day and the change from the day before to daily_sales
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_3.daily_sales AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.daily_sales")

# Your code here


# COMMAND ----------

# Check Exercise 2
result = spark.table(f"{CATALOG}.{SCHEMA}.daily_sales")
assert sorted(result.columns) == ["change", "day", "revenue"], f"The interviewer asked for the columns day, revenue and change. You have {result.columns}"

rows = [(str(row["day"])[:10], row["revenue"], row["change"]) for row in result.collect()]
days = [f"2026-05-{number:02d}" for number in range(1, 11)]
sales = dict(zip(days, [150, 200, 0, 150, 300, 0, 0, 250, 100, 250]))
changes = dict(zip(days, [None, 50, -200, 150, 150, -300, 0, 250, -150, 150]))
wrong_sales = [day for day, revenue, _ in rows if revenue != sales.get(day)]
wrong_changes = [day for day, _, change in rows if change != changes.get(day)]

assert sorted(day for day, _, _ in rows) == days, f"The interviewer wants one row for each day from 1 to 10 May. You have {len(rows)} rows: {sorted(day for day, _, _ in rows)}"
assert not wrong_sales, f"The sales of {wrong_sales} are not right. Look again at days with more than one order, and at what a day without orders should show"
assert days[0] not in wrong_changes, "The change of 1 May is not right. Look again at what the first day should show"
assert not wrong_changes, f"The change of {wrong_changes} is not right. Look again at which day each one is compared with"

passed("Exercise 2")
print("Exercise 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see what goes wrong with the table when you guess.

# COMMAND ----------

worth(2)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "Your query compares each row with the one before it. When is that the day before?"
# MAGIC 2. "Comparing with the day before puts all rows into one Spark task. Does that worry you?"
# MAGIC 3. "An order for 3 May arrives a week late. What changes?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(2, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Daily sales, another number
# MAGIC **Extra.** Finance has its own number for an average day. Once Exercise 2 has passed, run the next cell. It shows their number and which columns to hand in.
# MAGIC
# MAGIC Write finance's number and yours to `db_code.live_interview_round_3.daily_sales_gap`, one row each. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(2)

# COMMAND ----------

# EXERCISE_KEY: round3_cp3
# TODO: Save finance's number and yours to daily_sales_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_3.daily_sales_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.daily_sales_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 3
result = spark.table(f"{CATALOG}.{SCHEMA}.daily_sales_gap")
assert sorted(result.columns) == ["average_day", "days"], f"Hand in two columns, average_day and days. You have {result.columns}"

found = [(row["average_day"], row["days"]) for row in result.collect()]
shown = [f"{average} over {days} days" for average, days in found]
finance = [days for average, days in found if average == 200]
yours = [days for average, days in found if average == 140]

assert found, "Your table is empty"
assert len(found) == 2, f"Hand in two rows, one with finance's average and one with yours. You have {shown}"
assert finance, f"Finance's number is not in your table. You have {shown}"
assert yours, f"Your own average is not right yet. It has to fit your table from Exercise 2. You have {shown}"
assert finance == [7], f"Finance's average is there, but not with the right number of days. You have {shown}"
assert yours == [10], f"Your own average is right, but its number of days is not. You have {shown}"

passed("Checkpoint 3")
print("Checkpoint 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: The day each customer reached gold status
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: PySpark
# MAGIC
# MAGIC **In this task SQL is not allowed.** The check can't tell, so you have to keep to that yourself.
# MAGIC
# MAGIC The interviewer says: **"Customers get gold status at 500 dollars. When did each of them get there?"**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_3`):
# MAGIC - `payments`: `payment_id` (the payment number), `customer_id`, `amount` (some are negative), `paid_at`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.payments"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(3, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_3.gold_customers`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(3)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round3_ex3
# TODO: Save the customers who reached gold, and since when, to gold_customers
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.gold_customers")

# Your code here


# COMMAND ----------

# Check Exercise 3
result = spark.table(f"{CATALOG}.{SCHEMA}.gold_customers")
assert sorted(result.columns) == ["customer_id", "gold_since"], f"The interviewer asked for the columns customer_id and gold_since. You have {result.columns}"

rows = [(row["customer_id"], str(row["gold_since"])[:10]) for row in result.collect()]
customers = [customer for customer, _ in rows]
right = {"C1": "2026-05-03", "C2": "2026-05-05", "C3": "2026-05-09", "C5": "2026-05-08"}
wrong = [f"{customer} since {day}" for customer, day in rows if day != right.get(customer)]

assert rows, "Your table is empty"
assert len(customers) == len(set(customers)), f"The interviewer wants one row per customer, with the first day. You have {customers}"
assert not set(customers) - set(right), f"{sorted(set(customers) - set(right))} should not be on the list. Look again at customers who never got there"
assert set(customers) == set(right), f"{sorted(set(right) - set(customers))} should be on the list too. Look again at whether exactly 500 is enough, and at whether gold can be lost again"
assert not wrong, f"{wrong}: that is not the right day. Look again at refunds, at the moment of the day that counts, and at which day counts for somebody who got there twice"

passed("Exercise 3")
print("Exercise 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see what goes wrong with the list when you guess. For "Can they lose gold again?" it shows no result, because you find that one yourself in Checkpoint 5. If you leave the checkpoint out, look at its solution in `solutions/round-3-solutions.py`.

# COMMAND ----------

worth(3)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "C3 had 550 on 6 May at 10:00. Where in your query does that moment disappear?"
# MAGIC 2. "The job runs every night. Do you read all payments again?"
# MAGIC 3. "A payment from last week arrives today. Does your nightly job notice?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(3, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Gold customers, below 500 again
# MAGIC **Difficulty**: Medium | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"Add the first day after that on which they were below 500 again."**
# MAGIC
# MAGIC Take your query from Exercise 3 and change it. The rules, `customer_id` and `gold_since` stay the same. Add the column `below_again`: the date of the first day after `gold_since` with a balance below 500. Leave it empty when there is no such day. Write the result to `db_code.live_interview_round_3.gold_customers_below`.
# MAGIC
# MAGIC Then say aloud how the table would have to change if gold really ended on that day. When the check passes, it prints a good answer.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 3, and this check reads only the table. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_3.gold_customers_below AS <your query>`
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round3_cp4
# TODO: Save the gold customers with the first day after gold_since below 500 to gold_customers_below
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.gold_customers_below")

# Your code here


# COMMAND ----------

# Check Checkpoint 4
result = spark.table(f"{CATALOG}.{SCHEMA}.gold_customers_below")
assert sorted(result.columns) == ["below_again", "customer_id", "gold_since"], f"Hand in the columns customer_id, gold_since and below_again. You have {result.columns}"

rows = [(row["customer_id"], str(row["gold_since"])[:10], str(row["below_again"] or "empty")[:10]) for row in result.collect()]
gold = {"C1": "2026-05-03", "C2": "2026-05-05", "C3": "2026-05-09", "C5": "2026-05-08"}
below = {"C1": "empty", "C2": "2026-05-20", "C3": "empty", "C5": "2026-05-10"}
too_early = [f"{customer} on {day}" for customer, since, day in rows if day < since]
wrong = [f"{customer}: {day}" for customer, _, day in rows if day != below.get(customer)]

assert sorted(customer for customer, _, _ in rows) == sorted(gold), f"The list has the same customers as before, one row each. You have {[customer for customer, _, _ in rows]}"
assert {customer: since for customer, since, _ in rows} == gold, "gold_since is no longer the same as in Exercise 3"
assert not too_early, f"{too_early}: that is before they had gold. The interviewer asked for the first day after that"
assert not wrong, f"{wrong}: below_again is not right. Look again at whether exactly 500 is below 500, at which day counts when there are several, and at who should have an empty value"

passed("Checkpoint 4")
print("Checkpoint 4 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Gold customers, another number
# MAGIC **Extra.** Finance counts the gold customers too and gets another number. Once Exercise 3 has passed, run the next cell. It shows their number and which columns to hand in.
# MAGIC
# MAGIC Write the customers behind the gap to `db_code.live_interview_round_3.gold_customers_gap`. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 3, and this check reads only the table. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_3.gold_customers_gap AS <your query>`
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(3)

# COMMAND ----------

# EXERCISE_KEY: round3_cp5
# TODO: Save the rows behind the gap to gold_customers_gap
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_3.gold_customers_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 5
result = spark.table(f"{CATALOG}.{SCHEMA}.gold_customers_gap")
assert sorted(result.columns) == ["balance", "customer_id"], f"Hand in two columns, customer_id and balance. You have {result.columns}"

rows = [(row["customer_id"], row["balance"]) for row in result.collect()]
found = [customer for customer, _ in rows]
wrong = [customer for customer in found if customer != "C2"]

assert found, "Your table is empty"
assert not wrong, f"{wrong}: not behind the gap. Look for customers who are on your list and not on finance's"
assert len(found) == 1, f"One row per customer. You have {found}"
assert rows[0][1] == 300, f"The customer is right, the balance of {rows[0][1]} is not. Which balance makes finance leave this customer out?"

passed("Checkpoint 5")
print("Checkpoint 5 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Second go, some days later
# MAGIC In a few days, write the three queries again from scratch, with one clock of 20 minutes for all three.
# MAGIC
# MAGIC 1. Run the two set-up cells at the top.
# MAGIC 2. Set `start_again` to `True` in the next cell and run it. It deletes `best_products`, `daily_sales` and `gold_customers`. Then set it back to `False`.
# MAGIC 3. Run the interviewer cell of each exercise again. It prints the interviewer's answers, as long as your delivery and your questions are still in it.
# MAGIC 4. Start the clock and write the queries into the three empty cells below.
# MAGIC 5. Run the check cells of Exercises 1, 2 and 3 again. You're done when all three have passed.

# COMMAND ----------

start_again = False

if start_again:
    for table in ["best_products", "daily_sales", "gold_customers"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{table}")

# COMMAND ----------

# "Show me our two best products in each category." Write to best_products


# COMMAND ----------

# "Give me the sales for each day from 1 to 10 May, and whether we did better or worse than the day before." Write to daily_sales


# COMMAND ----------

# "Customers get gold status at 500 dollars. When did each of them get there?" In PySpark, write to gold_customers


# COMMAND ----------
# MAGIC %md
# MAGIC That was the live coding round: ask back, write the query against a clock, answer the follow-ups. For the questions you answer in words, sorted by level, go to [Interview Prep](https://dataengineer.wiki/interview-prep).
