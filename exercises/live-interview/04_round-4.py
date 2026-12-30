# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 4: JSON orders, double charges and website visits
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5 | **Total Time**: about 90 min with reading and set-up, without the checkpoints
# MAGIC
# MAGIC You get three questions the way an interviewer asks them: short, with something missing. You ask about what's missing, write the query against a clock and answer follow-ups. Each task ends with an extra: another team has a different number, and you find out why.
# MAGIC
# MAGIC **Run the set-up, then start with any task.** To see which tasks and rounds fit you, open `README.md` in this folder.
# MAGIC
# MAGIC **Solutions**: `solutions/round-4-solutions.py` has more hints, the solutions and the common mistakes.
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_4`):
# MAGIC - `messages` (Exercise 1)
# MAGIC - `charges` (Exercise 2)
# MAGIC - `page_views` (Exercise 3)

# COMMAND ----------

# MAGIC %run ./00_Setup

# COMMAND ----------

# MAGIC %run ./setup/round-4-setup

# COMMAND ----------
# MAGIC %md
# MAGIC `messages`, `charges` and `page_views` are now in `db_code.live_interview_round_4`.
# MAGIC
# MAGIC ## How a task runs
# MAGIC All three exercises go through the same steps:
# MAGIC
# MAGIC 1. **Read the question and look at the rows.** Say aloud what you will deliver and what you'd ask. Write both into the interviewer cell and run it to get the answers. The answers are fixed: they come out the same whatever you ask. So ask first, then read them.
# MAGIC 2. **Start a clock and write the query.** Say aloud what each step does. Then run the check.
# MAGIC 3. **See what each question is worth.** You see the wrong number you get when you guess instead of asking.
# MAGIC 4. **Answer the follow-ups aloud**, then compare with a good answer. No check reads what you say or write there.
# MAGIC 5. **Extra: another team has a different number.** Find the rows behind the gap between their number and yours. That way you practise checking your own total. Interviewers rarely ask for this, so leave it out when you're short of time.
# MAGIC
# MAGIC The extras are Checkpoints 1, 3 and 5. Checkpoints 2 and 4 change the question a little, for when you have time left.
# MAGIC
# MAGIC **What asking back sounds like.** The interviewer says: "Which products are we running out of?" You look at the rows and say:
# MAGIC
# MAGIC > "I'd give you one row per product, with what is left. The lamp has a stock of -2. I'd show that as 0, is that fine? And the desk is there twice, once per warehouse. I'd add the two up, or do you want them apart?"
# MAGIC
# MAGIC **Four questions to start every task with:** What is one row? Which rows count? What about empty values? What should come out? Each time you ask, name the row that made you ask and suggest an answer.
# MAGIC
# MAGIC **Good to know**
# MAGIC - Leave the setup notebook closed until you're done: it holds the interviewer's answers.
# MAGIC - Work cells are Python. SQL goes into `spark.sql("""...""")`. For plain SQL, add a cell of your own and put `%sql` in its first line.
# MAGIC - After a long break, run the two set-up cells again, then the check of the exercise you were in. Your saved results are still there.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Sales per product from the app's JSON orders
# MAGIC **Difficulty**: Hard | **Time**: ~15 min for the query, ~26 min for the whole task | **Language**: PySpark
# MAGIC
# MAGIC **In this task you write PySpark, without `spark.sql` or `%sql`.** Short expressions inside PySpark, such as `.filter("qty > 1")`, are fine. The check can't tell, so you have to keep to the rule yourself.
# MAGIC
# MAGIC The interviewer says: **"The app sends its orders as JSON. How much did we sell of each product?"**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_4`):
# MAGIC - `messages`: `message_id` (the message number), `sent_at` (the time the app sent it), `body` (the order as JSON text)
# MAGIC
# MAGIC Each `body` holds an `order_id` and a list called `items`. Each item has a `sku` (the product), a `qty` and a `price` (for one piece).
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver (what one row is, and which columns it has) and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.messages"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(1, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_4.sales_per_product`, with the columns the interviewer named. This is how you save it: `<your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.sales_per_product")`
# MAGIC
# MAGIC To put an unreadable message aside, it's enough in this task to leave it out of the sales and say aloud which one it is. You don't need a second table.
# MAGIC
# MAGIC **Start the clock now: 15 minutes.** Don't know how to start? Run `hint(1)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round4_ex1
# TODO: Save the sales per product to sales_per_product

# Your code here


# COMMAND ----------

# Check Exercise 1
result = spark.table(f"{CATALOG}.{SCHEMA}.sales_per_product")
assert sorted(result.columns) == ["revenue", "sku"], f"The interviewer asked for the columns sku and revenue. You have {result.columns}"

rows = [(row["sku"], row["revenue"]) for row in result.collect()]
products = [sku for sku, _ in rows]
revenue = dict(rows)

assert None not in products, "Your result has a row without a product. Look again at what an order without items sells"
assert sorted(products) == ["DESK", "LAMP", "MUG"], f"The interviewer wants one row for each product that was sold. You have {products}"
assert revenue.get("DESK") == 200, f"DESK shows {revenue.get('DESK')}, and that is not right. Look again at which message of an order counts"
assert revenue.get("LAMP") == 115, f"LAMP shows {revenue.get('LAMP')}, and that is not right. Look again at which message of an order counts, and whether all its items are still there"
assert revenue.get("MUG") == 50, f"MUG shows {revenue.get('MUG')}, and that is not right. Look again at whether all items of an order are still there, and at the quantity"

passed("Exercise 1")
print("Exercise 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC For each question worth asking, the next cell shows the wrong result you get when you guess instead.

# COMMAND ----------

worth(1)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answer aloud first, in two or three sentences. Then write it into the next cell and run it to see a good one.
# MAGIC
# MAGIC 1. "What happens if you turn the items into rows first and pick the newest message after that?"
# MAGIC 2. "A report reads these messages every hour. What would you change?"
# MAGIC 3. "How do you notice that a message got lost?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(1, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Sales per product, another number
# MAGIC **Extra.** Finance has its own number for these sales. Once Exercise 1 has passed, run the next cell. It shows their number and which columns to hand in.
# MAGIC
# MAGIC Write one row with those columns to `db_code.live_interview_round_4.sales_gap`. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 1. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_4.sales_gap AS <your query>`
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(1)

# COMMAND ----------

# EXERCISE_KEY: round4_cp1
# TODO: Save the message behind the gap and the four counts to sales_gap
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.sales_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 1
result = spark.table(f"{CATALOG}.{SCHEMA}.sales_gap")
assert sorted(result.columns) == ["message_id", "messages_in", "orders_used", "put_aside", "replaced"], f"Hand in the columns message_id, messages_in, replaced, put_aside and orders_used. You have {result.columns}"

rows = result.collect()
assert len(rows) == 1, f"Hand in one row. You have {len(rows)} rows"
row = rows[0].asDict()
counts = {name: row[name] or 0 for name in ("messages_in", "replaced", "put_aside", "orders_used")}

assert counts["messages_in"] == 7, f"messages_in shows {counts['messages_in']}. Count every message in the table"
assert counts["replaced"] == 1, f"replaced shows {counts['replaced']}. Count the messages that a newer one of the same order replaces"
assert counts["put_aside"] == 1, f"put_aside shows {counts['put_aside']}. Count only the messages you can't read"
assert counts["orders_used"] == 5, f"orders_used shows {counts['orders_used']}. Count every order you could read, also one that sells nothing"
assert row["message_id"] == 4, f"message_id shows {row['message_id']}, and that message is not behind the gap. Which message can't be in your sales, but may be in finance's?"

passed("Checkpoint 1")
print("Checkpoint 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Customers who were charged twice
# MAGIC **Difficulty**: Hard | **Time**: ~15 min for the query, ~26 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"Customers complain that we charged them twice. Who gets money back, and how much?"**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_4`):
# MAGIC - `charges`: `charge_id` (the charge number), `customer_id`, `amount`, `status`, `charged_at` (the time of the charge)
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.charges"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(2, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_4.refunds`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 15 minutes.** Don't know how to start? Run `hint(2)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round4_ex2
# TODO: Save the customers who get money back to refunds
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.refunds AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.refunds")

# Your code here


# COMMAND ----------

# Check Exercise 2
result = spark.table(f"{CATALOG}.{SCHEMA}.refunds")
assert sorted(result.columns) == ["customer_id", "refund"], f"The interviewer asked for the columns customer_id and refund. You have {result.columns}"

rows = [(row["customer_id"], row["refund"]) for row in result.collect()]
customers = [customer for customer, _ in rows]
refund = dict(rows)
extra = [customer for customer in customers if customer not in ("C1", "C2", "C7")]

assert len(customers) == len(refund), f"The interviewer wants one row per customer. You have {customers}"
assert not extra, f"{extra} should get nothing back. Look at their rows again: the status, the charge number, the amount, the order in time and the minutes between"
assert len(customers) == 3, f"Somebody who gets money back is missing. You have {customers}. Look again at what \"twice\" means"
assert refund.get("C1") == 40, f"C1 shows {refund.get('C1')}, and that is not right. Look again at which of the charges goes back"
assert refund.get("C2") == 50, f"C2 shows {refund.get('C2')}, and that is not right. Look again at how many of the three charges go back"
assert refund.get("C7") == 35, f"C7 shows {refund.get('C7')}, and that is not right. Look again at which of the charges goes back"

passed("Exercise 2")
print("Exercise 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see what goes wrong with the refunds when you guess.

# COMMAND ----------

worth(2)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "What do you get if you compare each charge with every other one of the same customer and amount?"
# MAGIC 2. "What if there are two billion charges?"
# MAGIC 3. "Can you run it again tomorrow?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(2, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Double charges, the other language
# MAGIC **Difficulty**: Medium | **Time**: ~10 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"Now the same in the other language."**
# MAGIC
# MAGIC If you wrote SQL in Exercise 2, now write PySpark. If you wrote PySpark, now write SQL. The rules and the columns stay the same. Write the result to `db_code.live_interview_round_4.refunds_again`. The check reads only the table, so it can't tell which language you used.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round4_cp2
# TODO: Save the refunds again, written in the other language, to refunds_again
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.refunds_again AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.refunds_again")

# Your code here


# COMMAND ----------

# Check Checkpoint 2
result = spark.table(f"{CATALOG}.{SCHEMA}.refunds_again")
assert sorted(result.columns) == ["customer_id", "refund"], f"The columns stay the same: customer_id and refund. You have {result.columns}"

rows = [(row["customer_id"], row["refund"]) for row in result.collect()]
customers = [customer for customer, _ in rows]
refund = dict(rows)
extra = [customer for customer in customers if customer not in ("C1", "C2", "C7")]

assert len(customers) == len(refund), f"The interviewer wants one row per customer. You have {customers}"
assert not extra, f"{extra} should get nothing back. Look at their rows again: the status, the charge number, the amount, the order in time and the minutes between"
assert len(customers) == 3, f"Somebody who gets money back is missing. You have {customers}. Look again at what \"twice\" means"
assert refund.get("C1") == 40, f"C1 shows {refund.get('C1')}, and that is not right. Look again at which of the charges goes back"
assert refund.get("C2") == 50, f"C2 shows {refund.get('C2')}, and that is not right. Look again at how many of the three charges go back"
assert refund.get("C7") == 35, f"C7 shows {refund.get('C7')}, and that is not right. Look again at which of the charges goes back"

passed("Checkpoint 2")
print("Checkpoint 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Double charges, another number
# MAGIC **Extra.** Finance has its own number for the refunds. Once Exercise 2 has passed, run the next cell. It shows their number and which column to hand in.
# MAGIC
# MAGIC Write the charges behind the gap to `db_code.live_interview_round_4.refunds_gap`. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(2)

# COMMAND ----------

# EXERCISE_KEY: round4_cp3
# TODO: Save the rows behind the gap to refunds_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.refunds_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.refunds_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 3
result = spark.table(f"{CATALOG}.{SCHEMA}.refunds_gap")
assert result.columns == ["charge_id"], f"Hand in one column, charge_id. You have {result.columns}"

found = [row["charge_id"] for row in result.collect()]
wrong = [charge for charge in found if charge != "X6"]

assert found, "Your table is empty"
assert not wrong, f"{wrong} is not behind the gap. Look for a charge that finance would pay back and you wouldn't. The first charge stays, for finance too"
assert len(found) == 1, f"One row per charge. You have {found}"

passed("Checkpoint 3")
print("Checkpoint 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: Website visits per day
# MAGIC **Difficulty**: Hard | **Time**: ~15 min for the query, ~26 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"How many visits does our website get per day?"**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_4`):
# MAGIC - `page_views`: `view_id` (the number of the page view), `user_id`, `viewed_at` (the time of the page view)
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.page_views"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(3, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_4.visits_per_day`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 15 minutes.** Don't know how to start? Run `hint(3)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round4_ex3
# TODO: Save the visits per day to visits_per_day
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.visits_per_day AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.visits_per_day")

# Your code here


# COMMAND ----------

# Check Exercise 3
result = spark.table(f"{CATALOG}.{SCHEMA}.visits_per_day")
assert sorted(result.columns) == ["day", "visits"], f"The interviewer asked for the columns day and visits. You have {result.columns}"

rows = [((row["day"] or "no day")[:10], row["visits"]) for row in result.selectExpr("CAST(day AS STRING) AS day", "visits").collect()]
days = sorted(day for day, _ in rows)
visits = dict(rows)

assert days == ["2026-05-01", "2026-05-02"], f"The interviewer wants one row per day, 1 May and 2 May. You have {days}"
assert visits.get("2026-05-01") == 4, f"1 May shows {visits.get('2026-05-01')}, and that is not right. Look again at when a visit ends, and at the order of a user's page views"
assert visits.get("2026-05-02") == 3, f"2 May shows {visits.get('2026-05-02')}, and that is not right. Look again at which day gets a visit, and at which page views count"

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
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "Your query compares each view with the one before it. What would the views without a user do there?"
# MAGIC 2. "Why 30 minutes?"
# MAGIC 3. "What if two billion page views come in every night?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(3, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Website visits per day in Tokyo
# MAGIC **Difficulty**: Easy | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"The times are in UTC. Now give me the days as they are in Tokyo, nine hours ahead."**
# MAGIC
# MAGIC Take your query from Exercise 3 and change it. The columns stay the same: `day` and `visits`. Write the result to `db_code.live_interview_round_4.visits_per_day_tokyo`. Then say aloud which time zone you'd use for reports. When the check passes, it prints a good answer.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round4_cp4
# TODO: Save the visits per day in Tokyo to visits_per_day_tokyo
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.visits_per_day_tokyo AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.visits_per_day_tokyo")

# Your code here


# COMMAND ----------

# Check Checkpoint 4
result = spark.table(f"{CATALOG}.{SCHEMA}.visits_per_day_tokyo")
assert sorted(result.columns) == ["day", "visits"], f"The columns stay the same: day and visits. You have {result.columns}"

rows = [((row["day"] or "no day")[:10], row["visits"]) for row in result.selectExpr("CAST(day AS STRING) AS day", "visits").collect()]
days = sorted(day for day, _ in rows)
visits = dict(rows)

assert days == ["2026-05-01", "2026-05-02"], f"The interviewer wants one row per day, 1 May and 2 May. You have {days}"
assert visits.get("2026-05-01") == 2, f"1 May shows {visits.get('2026-05-01')}, and that is not right. Look again at which way the clock moves"
assert visits.get("2026-05-02") == 5, f"2 May shows {visits.get('2026-05-02')}, and that is not right. The visits are the same as before. Only the day of a visit can change"

passed("Checkpoint 4")
print("Checkpoint 4 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: Website visits, another number
# MAGIC **Extra.** Marketing's web tool counts the visits too and gets another number. Once Exercise 3 has passed, run the next cell. It shows the tool's number and which columns to hand in.
# MAGIC
# MAGIC Write the visits behind the gap to `db_code.live_interview_round_4.visits_gap`. Say aloud why the web tool has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(3)

# COMMAND ----------

# EXERCISE_KEY: round4_cp5
# TODO: Save the rows behind the gap to visits_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_4.visits_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_4.visits_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 5
result = spark.table(f"{CATALOG}.{SCHEMA}.visits_gap")
assert sorted(result.columns) == ["user_id", "visit_start"], f"Hand in the columns user_id and visit_start. You have {result.columns}"

found = [(row["user_id"], row["visit_start"]) for row in result.selectExpr("user_id", "date_format(visit_start, 'yyyy-MM-dd HH:mm') AS visit_start").collect()]
right = [("U2", "2026-05-01 23:50"), ("U4", "2026-05-01 23:55")]
wrong_users = [visit for visit in found if visit[0] not in ("U2", "U4")]
wrong_starts = [visit for visit in found if visit[0] in ("U2", "U4") and visit not in right]

assert found, "Your table is empty"
assert not wrong_users, f"{wrong_users} is not behind the gap. Look for visits that the web tool counts for 2 May and you don't"
assert not wrong_starts, f"{wrong_starts}: the user is right, the time is not. visit_start is when the visit started by your rule, not where the web tool starts a new one"
assert len(found) == len(set(found)), f"One row per visit. You have {found}"
assert len(found) == 2, f"{found} belongs there, but it doesn't explain the whole gap. Compare the web tool's number with yours"

passed("Checkpoint 5")
print("Checkpoint 5 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Second go, some days later
# MAGIC In a few days, write the three queries again from scratch, with one clock of 20 minutes for all three.
# MAGIC
# MAGIC 1. Run the two set-up cells at the top.
# MAGIC 2. Set `start_again` to `True` in the next cell and run it. It deletes `sales_per_product`, `refunds` and `visits_per_day`. Then set it back to `False`.
# MAGIC 3. Run the interviewer cell of each exercise again. It prints the interviewer's answers, as long as your delivery and your questions are still in it.
# MAGIC 4. Start the clock and write the queries into the three empty cells below.
# MAGIC 5. Run the check cells of Exercises 1, 2 and 3 again.

# COMMAND ----------

start_again = False

if start_again:
    for table in ["sales_per_product", "refunds", "visits_per_day"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{table}")

# COMMAND ----------

# "The app sends its orders as JSON. How much did we sell of each product?" In PySpark, write to db_code.live_interview_round_4.sales_per_product


# COMMAND ----------

# "Customers complain that we charged them twice. Who gets money back, and how much?" Write to db_code.live_interview_round_4.refunds


# COMMAND ----------

# "How many visits does our website get per day?" Write to db_code.live_interview_round_4.visits_per_day


# COMMAND ----------
# MAGIC %md
# MAGIC This was practice for the live coding round. For the questions you answer in words, sorted by level, go to [Interview Prep](https://dataengineer.wiki/interview-prep).
