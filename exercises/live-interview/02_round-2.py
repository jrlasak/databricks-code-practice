# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 2: lost customers, categories and store totals
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5 | **Total Time**: about 80 min with reading and set-up, without the checkpoints
# MAGIC
# MAGIC You get three questions the way an interviewer asks them: short, with something missing. You ask about what's missing, write the query against a clock and answer follow-ups. Each task also has an extra: another team has a different number, and you find out why.
# MAGIC
# MAGIC **Run the two set-up cells below, then start with any task.** Not sure which tasks or rounds fit you? Look in `README.md` in this folder.
# MAGIC
# MAGIC **Solutions**: `solutions/round-2-solutions.py` has more hints, the solutions and the common mistakes.
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_2`):
# MAGIC - `customers` and `orders` (Exercise 1)
# MAGIC - `products`, `order_totals` and `order_lines` (Exercise 2)
# MAGIC - `store_orders` (Exercise 3)

# COMMAND ----------

# MAGIC %run ./00_Setup

# COMMAND ----------

# MAGIC %run ./setup/round-2-setup

# COMMAND ----------
# MAGIC %md
# MAGIC `customers`, `orders`, `products`, `order_totals`, `order_lines` and `store_orders` are now in `db_code.live_interview_round_2`.
# MAGIC
# MAGIC ## How a task runs
# MAGIC All three exercises follow the same steps:
# MAGIC
# MAGIC 1. **Read the question and look at the rows.** Say aloud what you will deliver and what you'd ask. Write both into the interviewer cell (`interviewer(...)`) and run it to get the answers. The answers are fixed: they come out the same whatever you ask. So ask first, then read them.
# MAGIC 2. **Start a clock and write the query.** Say aloud what each step does. Then run the check.
# MAGIC 3. **See what each question is worth.** A cell shows the wrong numbers you get when you guess instead of asking.
# MAGIC 4. **Answer the follow-ups aloud.** Then write them down and compare with good ones. No check reads them.
# MAGIC 5. **Do the checkpoints if you have time.** There are two kinds:
# MAGIC    - In Checkpoints 1, 2 and 5 another team has a different number, and you find out where the gap comes from. You practise checking your own total. Interviewers rarely ask for this, so skip these three first if time is short.
# MAGIC    - In Checkpoints 3 and 4 the interviewer asks for one more thing.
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
# MAGIC - After a long break, run the two set-up cells again, then the check of the exercise you were in. Your saved tables are still there. In Exercise 2, run your query cell again before the check, because it also sets a number the check needs.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Customers who don't buy from us any more
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"Sales wants to call the customers who don't buy from us any more. Who are they? Today is 30 June 2026."**
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_2`):
# MAGIC - `customers`: `customer_id`
# MAGIC - `orders`: `order_id`, `customer_id`, `status`, `order_date`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver: what one row is, and which columns it has. Ask at least two questions, aloud too. Write all of it into the cell after that and run it to get the answers.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.customers"))
display(spark.table(f"{CATALOG}.{SCHEMA}.orders"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(1, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_2.lost_customers`, with the columns the interviewer named. This is how you save it:
# MAGIC - SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_2.lost_customers AS <your query>`
# MAGIC - PySpark: `<your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.lost_customers")`
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(1)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round2_ex1
# TODO: Save the lost customers to lost_customers

# Your code here


# COMMAND ----------

# Check Exercise 1
result = spark.table(f"{CATALOG}.{SCHEMA}.lost_customers")
assert sorted(result.columns) == ["customer_id", "last_order_date"], f"The interviewer asked for the columns customer_id and last_order_date. You have {result.columns}"

rows = [(row["customer_id"], row["last_order_date"]) for row in result.collect()]
found = [customer for customer, _ in rows]
last_dates = {customer: str(day)[:10] if day else None for customer, day in rows}
right = {"C2": "2026-02-14", "C3": "2026-02-20", "C4": None, "C5": None, "C7": "2026-02-14"}
wrong = [customer for customer in found if customer not in right]

assert found, "Your list is empty. Look again at how you take away the customers who still buy, and at the orders with an empty value"
assert not wrong, f"{wrong} should not be on this list. Look again at how long without an order makes a customer lost, and at all their orders since then"
assert len(found) == len(set(found)), f"The interviewer wants one row per customer. You have {found}"
assert set(found) == set(right), f"Somebody is missing from this list. You have {found}. Look again at who can be on it, and at which orders count as buying"
assert last_dates == right, f"The customers are right, but not every last_order_date is. Look again at which orders count, and at which of them is the last. You have {last_dates}"

passed("Exercise 1")
print("Exercise 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC The next cell shows the wrong numbers you get when you guess instead of asking. One of them you find yourself in Checkpoint 1, so the cell doesn't give it away.

# COMMAND ----------

worth(1)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Now the interviewer asks about your query. Say each answer aloud first, in two or three sentences. Then write them into the next cell and run it to see good ones.
# MAGIC
# MAGIC 1. "Somebody looks for the lost customers with `customer_id NOT IN (...)`. In the brackets are the customers who bought since April. What comes out?"
# MAGIC 2. "Sales wants the list every morning. How much of the orders do you read each time?"
# MAGIC 3. "How do you test it?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(1, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Lost customers, another number
# MAGIC **Extra**, ~10 min. Finance counts the lost customers too and gets another number. Once Exercise 1 has passed, run the next cell. It shows their number, what to rebuild and which column to hand in.
# MAGIC
# MAGIC Write finance's list to `db_code.live_interview_round_2.finance_lost_customers`, one row per customer. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(1)

# COMMAND ----------

# EXERCISE_KEY: round2_cp1
# TODO: Save finance's list to finance_lost_customers
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_2.finance_lost_customers AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.finance_lost_customers")

# Your code here


# COMMAND ----------

# Check Checkpoint 1
result = spark.table(f"{CATALOG}.{SCHEMA}.finance_lost_customers")
assert result.columns == ["customer_id"], f"Hand in one column, customer_id. You have {result.columns}"

found = [row["customer_id"] for row in result.collect()]
wrong = [customer for customer in found if customer not in ("C2", "C3", "C7")]

assert found, "Your table is empty"
assert not wrong, f"Not on finance's list: {wrong}. Hand in finance's whole list, not only where it differs from yours. They use the same date as you, and cancelled orders don't count for them either"
assert len(found) == len(set(found)), f"One row per customer. You have {found}"
assert len(found) == 3, f"Right so far: {found}. But finance has more customers. They use the same date as you, and cancelled orders don't count for them either"

passed("Checkpoint 1")
print("Checkpoint 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Revenue per product category
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: PySpark
# MAGIC
# MAGIC **In this task SQL is not allowed.** The check can't tell, so it's up to you to stick to it.
# MAGIC
# MAGIC The interviewer says: **"How much money did each product category bring in?"**
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_2`):
# MAGIC - `order_totals`: `order_id`, `order_total`
# MAGIC - `order_lines`: `order_id`, `product_id`, `quantity`, `unit_price` (the price paid for one)
# MAGIC - `products`: `product_id`, `category`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver, and ask at least two questions. Write all of it into the cell after that and run it to get the answers.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.order_totals"))
display(spark.table(f"{CATALOG}.{SCHEMA}.order_lines"))
display(spark.table(f"{CATALOG}.{SCHEMA}.products"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(2, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_2.revenue_per_category`, with the columns the interviewer named.
# MAGIC
# MAGIC If you give products without a category a row of their own, that row may have any name. The check looks only at its revenue.
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(2)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round2_ex2
# TODO: Save the revenue per category to revenue_per_category
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.revenue_per_category")
left_out = 0  # Only if you leave something out of the table: write its revenue here

# Your code here


# COMMAND ----------

# Check Exercise 2
result = spark.table(f"{CATALOG}.{SCHEMA}.revenue_per_category")
assert sorted(result.columns) == ["category", "revenue"], f"The interviewer asked for the columns category and revenue. You have {result.columns}"

rows = [(row["category"], row["revenue"]) for row in result.collect()]
categories = ["Home", "Office"]
revenue = {category: value for category, value in rows if category in categories}
extra = [value or 0 for category, value in rows if category not in categories]
named_apart = globals().get("left_out") or 0

assert sorted(category for category, _ in rows if category in categories) == categories, f"The interviewer wants one row for each category in products. You have {[category for category, _ in rows]}"
assert revenue.get("Home") == 180, f"Home shows {revenue.get('Home')}, and that is not right. Look again at which column holds what a customer paid for a product, and at which products belong to Home"
assert revenue.get("Office") == 530, f"Office shows {revenue.get('Office')}, and that is not right. Look again at which column holds what a customer paid for a product, and at which products belong to Office"
assert not isinstance(named_apart, str), f"left_out should be a number without quotes. You have {named_apart!r}"
assert extra or named_apart, "Something is missing from your table, and left_out doesn't name it. Look again at the product without a category"
assert float(sum(extra)) + float(named_apart) == 24, f"Your other rows add up to {sum(extra)}, and left_out is {named_apart}. The product without a category belongs in one of the two, with its revenue, and nothing else does"

passed("Exercise 2", extra_row=bool(extra))
print("Exercise 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see the wrong numbers you get when you guess.

# COMMAND ----------

worth(2)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC The interviewer has more questions. Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "How do you notice that your join repeated or lost rows?"
# MAGIC 2. "The table gets big, and somebody adds up per product before the join. How would you see in the query profile whether it helped?"

# COMMAND ----------

my_answers = ["", ""]

good_answers(2, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Revenue per category, another number
# MAGIC **Extra**, ~15 min. Finance has its own number for the revenue. Once Exercise 2 has passed, run the next cell. It shows their number, which orders to look for and which columns to hand in.
# MAGIC
# MAGIC Write those orders to `db_code.live_interview_round_2.revenue_gap`, one row per order. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 2. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_2.revenue_gap AS <your query>`
# MAGIC
# MAGIC Don't scroll on to Checkpoint 3 before you're done here: its text gives away the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(2)

# COMMAND ----------

# EXERCISE_KEY: round2_cp2
# TODO: Save the rows behind the gap to revenue_gap
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.revenue_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 2
result = spark.table(f"{CATALOG}.{SCHEMA}.revenue_gap")
assert sorted(result.columns) == ["gap", "order_id"], f"Hand in two columns, order_id and gap. You have {result.columns}"

rows = [(row["order_id"], row["gap"]) for row in result.collect()]
found = [order for order, _ in rows]
right = {"O1": 10, "O3": 10, "O4": 5, "O5": 50}
wrong = [order for order in found if order not in right]

assert found, "Your table is empty"
assert not wrong, f"Not behind the gap: {wrong}. There finance has the same amount as you"
assert len(found) == len(set(found)), f"One row per order. You have {found}"
assert len(found) == 4, f"Right so far: {found}. But that doesn't explain the whole gap. Add up your gap column and compare it with finance's revenue minus yours"
assert dict(rows) == right, f"The orders are right, but not every gap is. It is finance's amount for the order minus yours. You have {[(order, str(gap)) for order, gap in rows]}"

passed("Checkpoint 2")
print("Checkpoint 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Revenue per category, one more line
# MAGIC **Difficulty**: Medium | **Time**: ~5 min after Checkpoint 2, ~15 min without it
# MAGIC
# MAGIC The interviewer says: **"Finance wants shipping as a line of its own. The gift card isn't shipping."**
# MAGIC
# MAGIC Shipping is the part of an order total that isn't in the order's lines. The gift card is the order without any lines.
# MAGIC
# MAGIC Start from your result in Exercise 2:
# MAGIC - Add one row, with `shipping` as its category. The columns stay the same: `category` and `revenue`.
# MAGIC - If you left something out in Exercise 2, leave it out here too. The check still reads `left_out`.
# MAGIC - Write the result to `db_code.live_interview_round_2.revenue_with_shipping`.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 2. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_2.revenue_with_shipping AS <your query>`
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round2_cp3
# TODO: Save the revenue per category, with one more row for shipping, to revenue_with_shipping
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.revenue_with_shipping")

# Your code here


# COMMAND ----------

# Check Checkpoint 3
result = spark.table(f"{CATALOG}.{SCHEMA}.revenue_with_shipping")
assert sorted(result.columns) == ["category", "revenue"], f"The columns stay the same: category and revenue. You have {result.columns}"

rows = [(row["category"], row["revenue"]) for row in result.collect()]
lines = ["Home", "Office", "shipping"]
revenue = {category: value for category, value in rows if category in lines}
extra = [value or 0 for category, value in rows if category not in lines]
named_apart = globals().get("left_out") or 0

assert sorted(category for category, _ in rows if category in lines) == lines, f"You need one row for each category in products and one called shipping. You have {[category for category, _ in rows]}"
assert revenue.get("shipping") == 25, f"shipping shows {revenue.get('shipping')}, and that is not right. Look again at which orders have shipping, and at how often you count each order total"
assert revenue.get("Home") == 180, f"Home shows {revenue.get('Home')}. The categories stay as they were in Exercise 2"
assert revenue.get("Office") == 530, f"Office shows {revenue.get('Office')}. The categories stay as they were in Exercise 2"
assert not isinstance(named_apart, str), f"left_out should be a number without quotes. You have {named_apart!r}"
assert float(sum(extra)) + float(named_apart) == 24, f"Your other rows add up to {sum(extra)}, and left_out is {named_apart}. The product without a category belongs in one of the two, as in Exercise 2"

passed("Checkpoint 3")
print("Checkpoint 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: Customers and average order per store, with a total
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"For each store, how many customers bought and what's the average order? And one line for the whole company."**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_2`):
# MAGIC - `store_orders`: `order_id`, `store_id`, `customer_id`, `amount`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver, and ask at least two questions. Write all of it into the cell after that and run it to get the answers.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.store_orders"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(3, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_2.customers_per_store`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(3)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round2_ex3
# TODO: Save the customers and the average order per store, and for the company, to customers_per_store
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_2.customers_per_store AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.customers_per_store")

# Your code here


# COMMAND ----------

# Check Exercise 3
result = spark.table(f"{CATALOG}.{SCHEMA}.customers_per_store")
assert sorted(result.columns) == ["avg_order", "customers", "store"], f"The interviewer asked for the columns store, customers and avg_order. You have {result.columns}"

rows = result.collect()
names = sorted(str(row["store"]) for row in rows)
customers = {row["store"]: row["customers"] for row in rows}
average = {row["store"]: row["avg_order"] for row in rows}

assert names == ["S1", "S2", "all stores", "online"], f"The rows are not right. Look again at what the interviewer calls the orders without a store, and at the line for the company. You have {names}"
for store, right in {"S1": 3, "S2": 2, "online": 4}.items():
    assert customers[store] == right, f"{store} shows {customers[store]} customers, and that is not right. Look again at somebody with two orders in one place"
assert customers["all stores"] == 5, f"all stores shows {customers['all stores']} customers, and that is not right. Look again at how often somebody counts in the total"
for store, right in {"S1": 25, "S2": 120, "online": 20, "all stores": 42}.items():
    assert average[store] == right, f"{store} shows an average of {average[store]}, and that is not right. Look again at what the average is per, and at which orders belong in this line"

passed("Exercise 3")
print("Exercise 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see the wrong numbers you get when you guess.

# COMMAND ----------

worth(3)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC The interviewer has more questions. Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "How does your query tell the company line from the online orders?"
# MAGIC 2. "What would you change with two billion orders?"

# COMMAND ----------

my_answers = ["", ""]

good_answers(3, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Customers per store, the other language
# MAGIC **Difficulty**: Medium | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"Now the same in the other language."**
# MAGIC
# MAGIC If you wrote SQL in Exercise 3, write PySpark now, or the other way round. The rules and the columns stay the same. Write the result to `db_code.live_interview_round_2.customers_per_store_again`. The check reads only the table, so it can't tell which language you used.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round2_cp4
# TODO: Save the customers and the average order per store again, written in the other language, to customers_per_store_again
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_2.customers_per_store_again AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.customers_per_store_again")

# Your code here


# COMMAND ----------

# Check Checkpoint 4
result = spark.table(f"{CATALOG}.{SCHEMA}.customers_per_store_again")
assert sorted(result.columns) == ["avg_order", "customers", "store"], f"The columns stay the same: store, customers and avg_order. You have {result.columns}"

rows = result.collect()
names = sorted(str(row["store"]) for row in rows)
customers = {row["store"]: row["customers"] for row in rows}
average = {row["store"]: row["avg_order"] for row in rows}

assert names == ["S1", "S2", "all stores", "online"], f"The rows are not right. Look again at what the interviewer calls the orders without a store, and at the line for the company. You have {names}"
for store, right in {"S1": 3, "S2": 2, "online": 4}.items():
    assert customers[store] == right, f"{store} shows {customers[store]} customers, and that is not right. Look again at somebody with two orders in one place"
assert customers["all stores"] == 5, f"all stores shows {customers['all stores']} customers, and that is not right. Look again at how often somebody counts in the total"
for store, right in {"S1": 25, "S2": 120, "online": 20, "all stores": 42}.items():
    assert average[store] == right, f"{store} shows an average of {average[store]}, and that is not right. Look again at what the average is per, and at which orders belong in this line"

passed("Checkpoint 4")
print("Checkpoint 4 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Customers per store, another number
# MAGIC **Extra**, ~10 min. Finance has its own numbers for the customers and the average order. Once Exercise 3 has passed, run the next cell. It shows their numbers, which customers to look for and which columns to hand in.
# MAGIC
# MAGIC Write those customers to `db_code.live_interview_round_2.customers_gap`, one row per customer. Say aloud why finance has other numbers. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(3)

# COMMAND ----------

# EXERCISE_KEY: round2_cp5
# TODO: Save the rows behind the gap to customers_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_2.customers_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_2.customers_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 5
result = spark.table(f"{CATALOG}.{SCHEMA}.customers_gap")
assert sorted(result.columns) == ["customer_id", "places"], f"Hand in two columns, customer_id and places. You have {result.columns}"

rows = [(row["customer_id"], row["places"]) for row in result.collect()]
found = [customer for customer, _ in rows]
right = {"C1": 3, "C2": 2, "C4": 2}
wrong = [customer for customer in found if customer not in right]

assert found, "Your table is empty"
assert not wrong, f"Not behind the gap: {wrong}. Finance counts them as often as you do"
assert len(found) == len(set(found)), f"One row per customer. You have {found}"
assert len(found) == 3, f"Right so far: {found}. But that doesn't explain the whole gap. Look again at who bought in more than one place"
assert dict(rows) == right, f"The customers are right, but not every number of places is. A store is one place, and so is online. You have {dict(rows)}"

passed("Checkpoint 5")
print("Checkpoint 5 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Second go, some days later
# MAGIC In a few days, write the three queries again from scratch, with one clock of 20 minutes for all three.
# MAGIC
# MAGIC 1. Run the two set-up cells at the top.
# MAGIC 2. Set `start_again` to `True` in the next cell and run it. It deletes `lost_customers`, `revenue_per_category` and `customers_per_store`. Then set it back to `False`, so the cell can't delete your new tables.
# MAGIC 3. Run the interviewer cell of each exercise again to see the interviewer's answers. Your delivery and your questions must still be in it.
# MAGIC 4. Start the clock and write the queries into the three empty cells below.
# MAGIC 5. Run the check cells of Exercises 1, 2 and 3 again.

# COMMAND ----------

start_again = False

if start_again:
    for table in ["lost_customers", "revenue_per_category", "customers_per_store"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{table}")

# COMMAND ----------

# "Sales wants to call the customers who don't buy from us any more. Who are they? Today is 30 June 2026." Write to lost_customers


# COMMAND ----------

# "How much money did each product category bring in?" In PySpark, write to revenue_per_category
left_out = 0  # Only if you leave something out of the table: write its revenue here


# COMMAND ----------

# "For each store, how many customers bought and what's the average order? And one line for the whole company." Write to customers_per_store


# COMMAND ----------
# MAGIC %md
# MAGIC This was practice for the live coding round. For the questions you answer in words, sorted by level, go to [Interview Prep](https://dataengineer.wiki/interview-prep).
