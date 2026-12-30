# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC # Live interview round 1: regions, open orders and a mailing list
# MAGIC **Topic**: Live interview | **Exercises**: 3 | **Checkpoints**: 5 | **Total Time**: about 70 min with reading and set-up, without the checkpoints
# MAGIC
# MAGIC You get three questions the way an interviewer asks them: short, with something missing. You ask about what's missing, write the query against a clock and answer follow-ups. Each task ends with an extra: another team has a different number, and you find out why.
# MAGIC
# MAGIC **Run the set-up, then start with any task.** Which tasks and rounds fit you: `README.md` in this folder.
# MAGIC
# MAGIC **Solutions**: `solutions/round-1-solutions.py` has more hints, the solutions and the common mistakes.
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_1`):
# MAGIC - `customers` and `orders` (Exercise 1)
# MAGIC - `order_changes` (Exercise 2)
# MAGIC - `signups` (Exercise 3)

# COMMAND ----------

# MAGIC %run ./00_Setup

# COMMAND ----------

# MAGIC %run ./setup/round-1-setup

# COMMAND ----------
# MAGIC %md
# MAGIC `customers`, `orders`, `order_changes` and `signups` are now in `db_code.live_interview_round_1`.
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
# MAGIC **How asking back sounds.** The interviewer says: "Which products are we running out of?" You look at the rows and say:
# MAGIC
# MAGIC > "I'd give you one row per product, with what is left. The lamp has a stock of -2. I'd show that as 0, is that fine? And the desk is there twice, once per warehouse. I'd add the two up, or do you want them apart?"
# MAGIC
# MAGIC **Four first questions for every task:** What is one row? Which rows count? What about empty values? What should come out? Each time you ask, name the row that made you ask and suggest an answer.
# MAGIC
# MAGIC **Working in this notebook**
# MAGIC - Leave the setup notebook closed until you're done: it holds the interviewer's answers.
# MAGIC - Work cells are Python. SQL goes into `spark.sql("""...""")`. For plain SQL, add a cell of your own and put `%sql` in its first line.
# MAGIC - After a long break, run the two set-up cells again, then the check of the exercise you were in. Your saved results are still there.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 1: Sales per region in March
# MAGIC **Difficulty**: Easy | **Time**: ~10 min for the query, ~18 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"How much did we sell in each region in March?"**
# MAGIC
# MAGIC **Tables** (in `db_code.live_interview_round_1`), all orders are from 2026:
# MAGIC - `customers`: `customer_id`, `region`
# MAGIC - `orders`: `order_id`, `customer_id`, `amount`, `status`, `order_date`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver (what one row is, and which columns it has) and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.customers"))
display(spark.table(f"{CATALOG}.{SCHEMA}.orders"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(1, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_1.sales_per_region`, with the columns the interviewer named. This is how you save it:
# MAGIC - SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_1.sales_per_region AS <your query>`
# MAGIC - PySpark: `<your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.sales_per_region")`
# MAGIC
# MAGIC **Start the clock now: 10 minutes.** Don't know how to start? Run `hint(1)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round1_ex1
# TODO: Save the sales per region to sales_per_region

# Your code here


# COMMAND ----------

# Check Exercise 1
result = spark.table(f"{CATALOG}.{SCHEMA}.sales_per_region")
assert sorted(result.columns) == ["region", "revenue"], f"The interviewer asked for the columns region and revenue. You have {result.columns}"

rows = [(row["region"], row["revenue"]) for row in result.collect()]
regions = ["East", "North", "South", "West"]
revenue = {region: value for region, value in rows if region in regions}
extra = [value or 0 for region, value in rows if region not in regions]

assert sorted(region for region, _ in rows if region in regions) == regions, f"The interviewer wants one row for each region in customers. You have {[region for region, _ in rows]}"
assert revenue.get("East") == 0, f"East shows {revenue.get('East')}. Look again at which days belong to March, and at what a region with no sales should show"
assert revenue.get("North") == 400, f"North shows {revenue.get('North')}, and that is not right. Look again at which statuses count and which days belong to March"
assert revenue.get("South") == 200, f"South shows {revenue.get('South')}, and that is not right. Look again at which days belong to March"
assert revenue.get("West") == 260, f"West shows {revenue.get('West')}, and that is not right. Look again at which statuses count"
assert not extra or sum(extra) == 100, f"Your extra rows add up to {sum(extra)}. Extra rows are fine for March sales that fit no region, and only for those"

passed("Exercise 1", extra_row=bool(extra))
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
# MAGIC 1. "What happens to East if you join first and filter for March after that?"
# MAGIC 2. "The table has two billion rows. What changes?"

# COMMAND ----------

my_answers = ["", ""]

good_answers(1, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 1: Sales per region, the other language
# MAGIC **Difficulty**: Easy | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"Now the same in the other language."**
# MAGIC
# MAGIC You wrote SQL? Now write PySpark, or the other way round. The rules and the columns stay the same. Write the result to `db_code.live_interview_round_1.sales_per_region_again`. The check reads only the table, so it can't tell which language you used.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round1_cp1
# TODO: Save the sales per region again, written in the other language, to sales_per_region_again
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_1.sales_per_region_again AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.sales_per_region_again")

# Your code here


# COMMAND ----------

# Check Checkpoint 1
result = spark.table(f"{CATALOG}.{SCHEMA}.sales_per_region_again")
assert sorted(result.columns) == ["region", "revenue"], f"The columns stay the same: region and revenue. You have {result.columns}"

rows = [(row["region"], row["revenue"]) for row in result.collect()]
regions = ["East", "North", "South", "West"]
revenue = {region: value for region, value in rows if region in regions}
extra = [value or 0 for region, value in rows if region not in regions]

assert sorted(region for region, _ in rows if region in regions) == regions, f"The interviewer wants one row for each region in customers. You have {[region for region, _ in rows]}"
assert revenue.get("East") == 0, f"East shows {revenue.get('East')}. Look again at which days belong to March, and at what a region with no sales should show"
assert revenue.get("North") == 400, f"North shows {revenue.get('North')}, and that is not right. Look again at which statuses count and which days belong to March"
assert revenue.get("South") == 200, f"South shows {revenue.get('South')}, and that is not right. Look again at which days belong to March"
assert revenue.get("West") == 260, f"West shows {revenue.get('West')}, and that is not right. Look again at which statuses count"
assert not extra or sum(extra) == 100, f"Your extra rows add up to {sum(extra)}. Extra rows are fine for March sales that fit no region, and only for those"

passed("Checkpoint 1")
print("Checkpoint 1 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 2: Sales per region, another number
# MAGIC **Extra.** Finance has its own number for March. Once Exercise 1 has passed, run the next cell. It shows their number, which orders to look for and which column to hand in.
# MAGIC
# MAGIC Write those orders to `db_code.live_interview_round_1.sales_gap`, one row per order. Say aloud why these orders are special. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(1)

# COMMAND ----------

# EXERCISE_KEY: round1_cp2
# TODO: Save the rows behind the gap to sales_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_1.sales_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.sales_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 2
result = spark.table(f"{CATALOG}.{SCHEMA}.sales_gap")
assert result.columns == ["order_id"], f"Hand in one column, order_id. You have {result.columns}"

found = [row["order_id"] for row in result.collect()]
wrong = [order for order in found if order not in ("O9", "O10")]

assert found, "Your table is empty"
assert not wrong, f"{wrong}: not behind the gap. Look for March sales that belong to none of the four regions"
assert len(found) == len(set(found)), f"One row per order. You have {found}"
assert len(found) == 2, f"{found} belongs there, but it doesn't explain the whole gap. Add up the amounts and compare"

passed("Checkpoint 2")
print("Checkpoint 2 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 2: Orders that are still open
# MAGIC **Difficulty**: Easy | **Time**: ~10 min for the query, ~18 min for the whole task | **Language**: SQL or PySpark
# MAGIC
# MAGIC The interviewer says: **"How many orders are still open, and what are they worth?"**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_1`):
# MAGIC - `order_changes`: `change_id` (the change number), `order_id`, `status`, `amount`, `updated_at` (the time of the change)
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.order_changes"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(2, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_1.open_orders_total`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 10 minutes.** Don't know how to start? Run `hint(2)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round1_ex2
# TODO: Save the number and the value of the open orders to open_orders_total
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_1.open_orders_total AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.open_orders_total")

# Your code here


# COMMAND ----------

# Check Exercise 2
result = spark.table(f"{CATALOG}.{SCHEMA}.open_orders_total")
assert sorted(result.columns) == ["open_orders", "open_value"], f"The interviewer asked for the columns open_orders and open_value. You have {result.columns}"

rows = result.collect()
assert len(rows) == 1, f"The interviewer wants one row with two numbers. You have {len(rows)} rows"
assert rows[0]["open_orders"] == 4, f"open_orders shows {rows[0]['open_orders']}, and that is not right. Look again at which change tells you what an order's status is today, and which statuses are open"
assert rows[0]["open_value"] == 480, f"open_value shows {rows[0]['open_value']}, and that is not right. Look again at which amount of an order counts"

passed("Exercise 2")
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
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "Suppose you sort the changes by time only. What do `ROW_NUMBER` and `RANK` do with order `A2`?"
# MAGIC 2. "Two billion changes, and the dashboard asks every five minutes?"

# COMMAND ----------

my_answers = ["", ""]

good_answers(2, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 3: Open orders at the end of last Friday
# MAGIC **Difficulty**: Easy | **Time**: ~5 min, if you have time
# MAGIC
# MAGIC The interviewer says: **"How many were open at the end of last Friday, 1 May?"**
# MAGIC
# MAGIC Take your query from Exercise 2 and change it. The columns stay the same: `open_orders` and `open_value`. Write the result to `db_code.live_interview_round_1.open_orders_on_friday`. Then say aloud whether this number can still change. When the check passes, it prints a good answer.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round1_cp3
# TODO: Save the number and the value of the orders open at the end of 1 May to open_orders_on_friday
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_1.open_orders_on_friday AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.open_orders_on_friday")

# Your code here


# COMMAND ----------

# Check Checkpoint 3
result = spark.table(f"{CATALOG}.{SCHEMA}.open_orders_on_friday")
assert sorted(result.columns) == ["open_orders", "open_value"], f"The columns stay the same: open_orders and open_value. You have {result.columns}"

rows = result.collect()
assert len(rows) == 1, f"The interviewer wants one row with two numbers. You have {len(rows)} rows"
assert rows[0]["open_orders"] == 3, f"open_orders shows {rows[0]['open_orders']}, and that is not right. Look again at which changes were already there when Friday ended"
assert rows[0]["open_value"] == 240, f"open_value shows {rows[0]['open_value']}, and that is not right. Look again at which amounts were known when Friday ended"

passed("Checkpoint 3")
print("Checkpoint 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 4: Open orders, another number
# MAGIC **Extra.** Finance counts the open orders too and gets another number. Once Exercise 2 has passed, run the next cell. It shows their number and which column to hand in.
# MAGIC
# MAGIC Write the orders behind the gap to `db_code.live_interview_round_1.open_orders_gap`. Say aloud why finance has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(2)

# COMMAND ----------

# EXERCISE_KEY: round1_cp4
# TODO: Save the rows behind the gap to open_orders_gap
# Save it: spark.sql("CREATE OR REPLACE TABLE db_code.live_interview_round_1.open_orders_gap AS <your query>")
# or <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.open_orders_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 4
result = spark.table(f"{CATALOG}.{SCHEMA}.open_orders_gap")
assert result.columns == ["order_id"], f"Hand in one column, order_id. You have {result.columns}"

found = [row["order_id"] for row in result.collect()]
wrong = [order for order in found if order not in ("A2", "A4", "A6")]

assert found, "Your table is empty"
assert not wrong, f"{wrong}: not behind the gap. You count these orders too"
assert len(found) == len(set(found)), f"One row per order. You have {found}"
assert len(found) == 3, f"{found} belongs there, but it doesn't explain the whole gap. Compare finance's number with yours"

passed("Checkpoint 4")
print("Checkpoint 4 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Exercise 3: The mailing list for tomorrow
# MAGIC **Difficulty**: Medium | **Time**: ~12 min for the query, ~22 min for the whole task | **Language**: PySpark
# MAGIC
# MAGIC **In this task SQL is not allowed.** The check can't tell, so you have to keep to that yourself.
# MAGIC
# MAGIC The interviewer says: **"We're sending a mail tomorrow. Get me the list of people from our sign-ups."**
# MAGIC
# MAGIC **Table** (in `db_code.live_interview_round_1`):
# MAGIC - `signups`: `signup_id` (the sign-up number), `email`, `wants_mail` (true or false), `signed_up_at`
# MAGIC
# MAGIC Run the next cell and look at the rows. Then say aloud what you will deliver and at least two questions. Write them into the cell after it and run it.

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.signups"))

# COMMAND ----------

my_delivery = ""
my_questions = ["", ""]

interviewer(3, my_delivery, my_questions)

# COMMAND ----------
# MAGIC %md
# MAGIC Write the result to `db_code.live_interview_round_1.mailing_list`, with the columns the interviewer named.
# MAGIC
# MAGIC **Start the clock now: 12 minutes.** Don't know how to start? Run `hint(3)` in a new cell. Time is up? Say aloud what works and what is missing. Then finish without the clock.
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

# EXERCISE_KEY: round1_ex3
# TODO: Save the people who get the mail to mailing_list
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.mailing_list")

# Your code here


# COMMAND ----------

# Check Exercise 3
result = spark.table(f"{CATALOG}.{SCHEMA}.mailing_list")
assert sorted(result.columns) == ["email", "signup_id"], f"The interviewer asked for the columns email and signup_id. You have {result.columns}"

rows = [(row["email"], row["signup_id"]) for row in result.collect()]
emails = [email or "" for email, _ in rows]
right = {"ben@mail.com": 4, "cleo@mail.com": 6, "dan@mail.com": 10, "eva@mail.com": 11}

assert all(email.strip() for email in emails), "Your list has a row without an address. Look again at sign-ups without an email"
assert all(email == email.strip().lower() for email in emails), f"The interviewer wants emails in small letters without spaces around them. You have {emails}"
assert len(emails) == len(set(emails)), f"Somebody gets the mail twice. You have {sorted(emails)}"
assert not set(emails) - set(right), f"{sorted(set(emails) - set(right))} should not get this mail. Look again at which sign-up of a person counts"
assert set(emails) == set(right), f"Somebody who wants the mail is missing. You have {sorted(emails)}"
assert dict(rows) == right, f"The people are right, but not every signup_id is. Look again at which sign-up of a person counts. You have {dict(rows)}"

passed("Exercise 3")
print("Exercise 3 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### What each question is worth
# MAGIC Run the next cell to see what goes wrong with the list when you guess.

# COMMAND ----------

worth(3)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Follow-ups
# MAGIC Say your answers aloud first. Then write them into the next cell and run it to compare.
# MAGIC
# MAGIC 1. "What happens if you pick the newest sign-up first and clean the email after that?"
# MAGIC 2. "Which mistake is worse, one mail too many or one too few?"
# MAGIC 3. "The job got slow last week. Where do you look first?"

# COMMAND ----------

my_answers = ["", "", ""]

good_answers(3, my_answers)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Checkpoint 5: The mailing list, another number
# MAGIC **Extra.** The tool that sends the mail has more contacts than your list has people. Once Exercise 3 has passed, run the next cell. It shows the tool's number and which column to hand in.
# MAGIC
# MAGIC Write the sign-ups behind the gap to `db_code.live_interview_round_1.mailing_list_gap`. Say aloud why the tool has another number. When the check passes, it prints the reason.
# MAGIC
# MAGIC SQL is allowed again: the PySpark rule was only for Exercise 3. To save with SQL: `CREATE OR REPLACE TABLE db_code.live_interview_round_1.mailing_list_gap AS <your query>`
# MAGIC
# MAGIC The cell after your query is the check. Run it without reading it: it contains the right result.

# COMMAND ----------

other_number(3)

# COMMAND ----------

# EXERCISE_KEY: round1_cp5
# TODO: Save the rows behind the gap to mailing_list_gap
# Save it: <your DataFrame>.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("db_code.live_interview_round_1.mailing_list_gap")

# Your code here


# COMMAND ----------

# Check Checkpoint 5
result = spark.table(f"{CATALOG}.{SCHEMA}.mailing_list_gap")
assert result.columns == ["signup_id"], f"Hand in one column, signup_id. You have {result.columns}"

found = [row["signup_id"] for row in result.collect()]
wrong = [signup for signup in found if signup not in (2, 3, 12)]

assert found, "Your table is empty"
assert not wrong, f"{wrong}: not behind the gap. Would a mail tool keep this as a contact, and is it missing from your list?"
assert len(found) == len(set(found)), f"One row per sign-up. You have {found}"
assert len(found) == 3, f"{found} belongs there, but it doesn't explain the whole gap. Compare the mail tool's number with yours"

passed("Checkpoint 5")
print("Checkpoint 5 passed!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Second go, some days later
# MAGIC In a few days, write the three queries again from scratch, with one clock of 20 minutes for all three.
# MAGIC
# MAGIC 1. Run the two set-up cells at the top.
# MAGIC 2. Set `start_again` to `True` in the next cell and run it. It deletes `sales_per_region`, `open_orders_total` and `mailing_list`. Then set it back to `False`.
# MAGIC 3. Run the interviewer cell of each exercise again. It prints the interviewer's answers, as long as your delivery and your questions are still in it.
# MAGIC 4. Start the clock and write the queries into the three empty cells below.
# MAGIC 5. Run the check cells of Exercises 1, 2 and 3 again.

# COMMAND ----------

start_again = False

if start_again:
    for table in ["sales_per_region", "open_orders_total", "mailing_list"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{table}")

# COMMAND ----------

# "How much did we sell in each region in March?" Write to sales_per_region


# COMMAND ----------

# "How many orders are still open, and what are they worth?" Write to open_orders_total


# COMMAND ----------

# "We're sending a mail tomorrow. Get me the list of people from our sign-ups." In PySpark, write to mailing_list


# COMMAND ----------
# MAGIC %md
# MAGIC This was practice for the live coding round. For the questions you answer in words, sorted by level, go to [Interview Prep](https://dataengineer.wiki/interview-prep).
