# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC ### Setup: Live interview round 4
# MAGIC The round runs this notebook for you with `%run`. Leave it closed until you're done: it holds the interviewer's answers.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_4"
BASE_SCHEMA = "live_interview"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# All times in this round are UTC, whatever the time zone of your workspace
spark.sql("SET TIME ZONE 'UTC'")

# COMMAND ----------

# Exercise 1: 7 messages from 1 May, one order as JSON text in each
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.messages (message_id INT, sent_at TIMESTAMP, body STRING)")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.messages VALUES
        (1, TIMESTAMP '2026-05-01 09:00:00', '{{"order_id":"A1","items":[{{"sku":"LAMP","qty":2,"price":30}},{{"sku":"MUG","qty":1,"price":10}}]}}'),
        (2, TIMESTAMP '2026-05-01 10:00:00', '{{"order_id":"A2","items":[{{"sku":"DESK","qty":1,"price":200}}]}}'),
        (3, TIMESTAMP '2026-05-01 13:00:00', '{{"order_id":"A3","items":[{{"sku":"LAMP","qty":1,"price":30}}]}}'),
        (4, TIMESTAMP '2026-05-01 12:00:00', '{{"order_id":"A4","items":[{{"sku":"DESK","qty":1,"pri'),
        (5, TIMESTAMP '2026-05-01 11:00:00', '{{"order_id":"A3","items":[{{"sku":"LAMP","qty":1,"price":30}},{{"sku":"DESK","qty":1,"price":200}}]}}'),
        (6, TIMESTAMP '2026-05-01 14:00:00', '{{"order_id":"A5","items":[]}}'),
        (7, TIMESTAMP '2026-05-01 15:00:00', '{{"order_id":"A6","items":[{{"sku":"MUG","qty":4,"price":10}},{{"sku":"LAMP","qty":1,"price":25}}]}}')
""")

# COMMAND ----------

# Exercise 2: 15 rows with charges from 4 May
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.charges
        (charge_id STRING, customer_id STRING, amount DECIMAL(10,2), status STRING, charged_at TIMESTAMP)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.charges VALUES
        ('X1',  'C1', 40, 'paid',   TIMESTAMP '2026-05-04 10:00:00'),
        ('X2',  'C1', 40, 'paid',   TIMESTAMP '2026-05-04 10:04:00'),
        ('X3',  'C2', 25, 'paid',   TIMESTAMP '2026-05-04 12:00:00'),
        ('X4',  'C2', 25, 'paid',   TIMESTAMP '2026-05-04 12:03:00'),
        ('X5',  'C2', 25, 'paid',   TIMESTAMP '2026-05-04 12:07:00'),
        ('X6',  'C3', 57, 'paid',   TIMESTAMP '2026-05-04 17:30:00'),
        ('X7',  'C3', 57, 'paid',   TIMESTAMP '2026-05-04 09:00:00'),
        ('X8',  'C4', 80, 'failed', TIMESTAMP '2026-05-04 11:00:00'),
        ('X9',  'C4', 80, 'paid',   TIMESTAMP '2026-05-04 11:01:00'),
        ('X10', 'C5', 30, 'paid',   TIMESTAMP '2026-05-04 14:00:00'),
        ('X10', 'C5', 30, 'paid',   TIMESTAMP '2026-05-04 14:00:00'),
        ('X11', 'C6', 15, 'paid',   TIMESTAMP '2026-05-04 15:00:00'),
        ('X12', 'C6', 20, 'paid',   TIMESTAMP '2026-05-04 15:02:00'),
        ('X13', 'C7', 35, 'paid',   TIMESTAMP '2026-05-04 16:00:00'),
        ('X14', 'C7', 35, 'paid',   TIMESTAMP '2026-05-04 16:10:00')
""")

# COMMAND ----------

# Exercise 3: 15 page views from 1 and 2 May
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.page_views (view_id INT, user_id STRING, viewed_at TIMESTAMP)")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.page_views VALUES
        ( 1, 'U1', TIMESTAMP '2026-05-01 09:00:00'),
        ( 2, 'U1', TIMESTAMP '2026-05-01 09:50:00'),
        ( 3, 'U1', TIMESTAMP '2026-05-01 09:20:00'),
        ( 4, 'U1', TIMESTAMP '2026-05-01 11:00:00'),
        ( 5, 'U2', TIMESTAMP '2026-05-01 23:50:00'),
        ( 6, 'U2', TIMESTAMP '2026-05-02 00:10:00'),
        ( 7, 'U2', TIMESTAMP '2026-05-02 00:35:00'),
        ( 8, 'U4', TIMESTAMP '2026-05-01 23:55:00'),
        ( 9, 'U4', TIMESTAMP '2026-05-02 00:05:00'),
        (10, 'U3', TIMESTAMP '2026-05-02 08:00:00'),
        (11, 'U3', TIMESTAMP '2026-05-02 08:31:00'),
        (12, 'U1', TIMESTAMP '2026-05-02 10:00:00'),
        (13, NULL, TIMESTAMP '2026-05-02 12:00:00'),
        (14, NULL, TIMESTAMP '2026-05-02 12:10:00'),
        (15, NULL, TIMESTAMP '2026-05-02 12:20:00')
""")

# COMMAND ----------

for table, rows in {"messages": 7, "charges": 15, "page_views": 15}.items():
    found = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    assert found == rows, f"{CATALOG}.{SCHEMA}.{table} has {found} rows instead of {rows}. Run the set-up cells again."

# COMMAND ----------

# What the interviewer says, per exercise. In "worth_asking" and "added": the answer, and what a wrong guess gives.
TASKS = {
    1: {
        "deliver": "One row per product, with its sales.",
        "columns": "sku (the product), revenue",
        "worth_asking": [
            ("Can the same order come twice?",
             "Yes. The newer message replaces the older one.",
             "If you count both messages, the total is 595. If you keep the older one, it is 565."),
            ("What do I do with a message I can't read?",
             "Don't guess and don't lose it: put it aside and say so.",
             "Your total is 365, the same as with the right query, but nobody knows that an order is missing."),
            ("Is an order without items a mistake?",
             "No, it sells nothing.",
             "If you call it broken, you report 2 broken orders, and only 1 is."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only one row per message with its order id, no items yet. Say: \"First I check which messages I can read and which orders they belong to.\"",
        "good_answers": [
            "Then one order is several rows. If I keep one row per order, I lose items: A1 has a lamp and a mug, and only one of them would stay. So first one message per order, then the items.",
            "I read the text once, when it is loaded, and store columns. Reports never touch the text again. The raw text stays, so that unreadable messages can be repaired.",
            "After each load I count all messages received so far. Each one was used as an order, replaced by a newer one or put aside, so these three counts must add up to the messages received. One message put aside is enough for an alert. A message that never arrived isn't in these totals, so I also compare my number of orders with the app's.",
        ],
        "other_number": "Finance has 545 from 6 orders. Which message is behind the gap, and what happened to all the others?",
        "hand_in": "one row. Columns: message_id (the message behind the gap), messages_in, replaced, put_aside, orders_used. The last four are counts: messages_in is the sum of the other three.",
    },
    2: {
        "deliver": "One row per customer who gets money back, with the amount.",
        "columns": "customer_id, refund",
        "worth_asking": [
            ("Do failed charges count?",
             "No, they took no money.",
             "C4 gets 80 back without being charged twice, and you pay back 205 in total."),
            ("The same charge number is there twice. Is that two charges?",
             "No, it's one charge that was sent to us twice.",
             "C5 gets 30 back without being charged twice, and you pay back 155 in total."),
            ("Three charges in a row: how many go back?",
             "The first stays, the others go back.",
             "With one refund per customer, C2 gets only 25 and the total is 100. If the first charge goes back too, the total is 225."),
        ],
        "added": [
            ("\"Twice\" means the same customer and the same amount, at most 10 minutes after the charge before.",
             "If you leave out the amount, C6 gets 20 back for two different purchases, and you pay back 145 in total."),
        ],
        "hint": "Write a smaller query first: only the charges that took money, each number once, with the time of the charge before next to it. Say: \"I leave the refunds for now and first put each charge next to the one before it.\"",
        "good_answers": [
            "Three charges make three pairs, so C2 would get 75 back, not 50. I put each charge next to the one before it, and then it can be paid back only once.",
            "Then I can't compare each charge with every other one: 100,000 equal charges of one customer make about 5 billion pairs. I sort once per customer and amount and look only at the charge before.",
            "Yes, if I save each refund with its charge number and skip the charges that are already there. Otherwise the second run pays twice. And somebody checks the list first, because a person can really buy two coffees in five minutes.",
        ],
        "other_number": "Finance wants to pay back 182. Which charges are behind the gap?",
        "hand_in": "one row per charge that finance would pay back and you wouldn't. Column: charge_id",
    },
    3: {
        "deliver": "One row per day, with the number of visits that started on it.",
        "columns": "day, visits",
        "worth_asking": [
            ("When does a visit end?",
             "After more than 30 minutes without a page view.",
             "With one visit per user and day you get 3 visits for 1 May and 4 for 2 May. With a limit of 20 minutes you get 5 and 4."),
            ("A visit runs past midnight. Which day gets it?",
             "The day it started.",
             "If you take the day it ended, 1 May has 2 visits."),
            ("What about views without a user?",
             "Leave them out.",
             "If you keep them, 2 May has 4 visits."),
        ],
        "added": [
            ("After exactly 30 minutes it is still the same visit.",
             "If you start a new visit there, 1 May has 5 visits."),
        ],
        "hint": "Write a smaller query first: only the page views, each with the time of the same user's view before it. Say: \"First I find where a new visit starts. Counting comes after that.\"",
        "good_answers": [
            "They'd look like one person, because all rows without a user end up together. That is one visit too many on 2 May, 4 instead of 3. In a big table they'd also all land in one task.",
            "It is a habit, not a law. Here 20 minutes gives 9 visits, 30 gives 7 and 60 gives 6. I'd keep the one marketing already uses, so that reports can be compared.",
            "I don't read everything again, only the new day and the visits still open at the end of the day before. A visit is finished only when more than 30 minutes have passed without a new view.",
        ],
        "other_number": "Marketing's web tool shows 5 visits for 2 May. It also uses 30 minutes and leaves out views without a user. Which visits are behind the gap?",
        "hand_in": "one row per visit, as you count visits. Columns: user_id, visit_start (the time of the first page view in your visit, not in the web tool's)",
    },
}

# Printed when a checkpoint is passed.
AFTERWARDS = {
    "Checkpoint 1": "The reason: one message arrived cut off, and its order dropped out of your sales without an error. Finance has that order from the payment provider. Finance's total is right, but nobody can split the 180 by product. So your report shows 365, split by product, with a line under it: one order of 180 is missing, products unknown. Then you ask for the message to be sent again.",
    "Checkpoint 3": "The reason: finance counts the same amount on the same day as charged twice. C3 made two purchases, one in the morning and one in the evening. You are right, and finance would pay back a real purchase.",
    "Checkpoint 4": "What you could say: \"I store UTC, use one time zone for all reports and write it next to the number.\"",
    "Checkpoint 5": "The reason: the web tool ends every visit at midnight, so a visit that runs past it counts on both days. Both numbers are right, once you name them: the tool counts the visits seen on a day, and you count the visits that started on it.",
}

# COMMAND ----------

import textwrap

DONE = {}  # the steps you've passed since the set-up ran


def show(text, indent=""):
    for line in text.split("\n"):
        print(textwrap.fill(line, 100, initial_indent=indent, subsequent_indent=indent, break_on_hyphens=False))


def interviewer(task, my_delivery, my_questions):
    """The interviewer's answers, once you have written your own questions."""
    if not my_delivery.strip() or sum(1 for question in my_questions if question.strip()) < 2:
        show("Say it aloud first. Then write what you will deliver into my_delivery and at least two questions into my_questions, and run this cell again.")
        return
    t = TASKS[task]
    show(f"What you could say: \"{t['deliver']}\"")
    show(f"Columns: {t['columns']}")
    print("\nWorth asking")
    for number, (question, answer, _) in enumerate(t["worth_asking"], 1):
        show(f"{number}. \"{question}\"")
        show(answer, "   ")
    if t["added"]:
        print("\nThe interviewer adds this")
        for rule, _ in t["added"]:
            show(rule, "   ")
    show("\nAsked something else? Check whether the rows answer it. If not, decide, and say your rule aloud.")


def hint(task):
    """A way to start when the page stays blank."""
    show(TASKS[task]["hint"])


def passed(step, extra_row=False):
    """Notes that a check has passed. The check cells call this."""
    DONE[step] = {"extra_row": extra_row}
    if step in AFTERWARDS:
        show(AFTERWARDS[step])


def worth(task):
    """What you get when you guess instead of asking."""
    if f"Exercise {task}" not in DONE:
        show(f"First pass the check of Exercise {task}.")
        return
    t = TASKS[task]
    for number, (question, _, price) in enumerate(t["worth_asking"], 1):
        show(f"{number}. \"{question}\"")
        show(price, "   ")
    for rule, price in t["added"]:
        show(f"Nobody expects you to ask about this one: {rule}")
        show(price, "   ")


def good_answers(task, my_answers):
    """A good answer to each follow-up you have answered yourself."""
    for number, (good, mine) in enumerate(zip(TASKS[task]["good_answers"], my_answers), 1):
        show(f"{number}. {good if mine.strip() else 'Say your answer aloud first, then write it down and run this cell again.'}")


def other_number(task):
    """The number another team has."""
    if f"Exercise {task}" not in DONE:
        show(f"First pass the check of Exercise {task}.")
        return
    t = TASKS[task]
    show(t["other_number_extra_row"] if DONE[f"Exercise {task}"]["extra_row"] else t["other_number"])
    show(f"Hand in: {t['hand_in']}")
