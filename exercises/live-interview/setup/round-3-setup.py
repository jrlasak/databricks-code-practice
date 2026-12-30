# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC ### Setup: Live interview round 3
# MAGIC The round runs this notebook for you with `%run`. Leave it closed until you're done: it holds the interviewer's answers.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_3"
BASE_SCHEMA = "live_interview"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# Exercise 1: 8 products in 3 categories
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.products
        (product_id STRING, category STRING, list_price DECIMAL(10,2))
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.products VALUES
        ('P1', 'Home',    43),
        ('P2', 'Home',    50),
        ('P3', 'Home',   125),
        ('P4', 'Home',     3),
        ('P5', 'Office', 250),
        ('P6', 'Office', 110),
        ('P7', 'Office',  95),
        ('P8', 'Garden',  40)
""")

# Exercise 1: 11 sales of these products
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.sales
        (product_id STRING, quantity INT, unit_price DECIMAL(10,2))
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.sales VALUES
        ('P1',  4,  43),
        ('P1',  6,  38),
        ('P2',  3,  50),
        ('P2',  2,  50),
        ('P3',  2, 125),
        ('P4', 30,   3),
        ('P5',  2, 250),
        ('P6',  3,  60),
        ('P6',  2,  60),
        ('P7',  4,  95),
        ('P8',  3,  40)
""")

# COMMAND ----------

# Exercise 2: 9 orders from 1 to 10 May
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.orders
        (order_id STRING, order_date DATE, amount DECIMAL(10,2))
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.orders VALUES
        ('O1', DATE '2026-05-01', 100),
        ('O2', DATE '2026-05-01',  50),
        ('O3', DATE '2026-05-02', 200),
        ('O4', DATE '2026-05-04', 150),
        ('O5', DATE '2026-05-05', 180),
        ('O6', DATE '2026-05-05', 120),
        ('O7', DATE '2026-05-08', 250),
        ('O8', DATE '2026-05-09', 100),
        ('O9', DATE '2026-05-10', 250)
""")

# COMMAND ----------

# Exercise 3: 16 payments from 1 to 20 May
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.payments
        (payment_id INT, customer_id STRING, amount DECIMAL(10,2), paid_at TIMESTAMP)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.payments VALUES
        ( 1, 'C1',  200, TIMESTAMP '2026-05-01 10:00:00'),
        ( 2, 'C1',  300, TIMESTAMP '2026-05-03 10:00:00'),
        ( 3, 'C2',  400, TIMESTAMP '2026-05-02 10:00:00'),
        ( 4, 'C2',  100, TIMESTAMP '2026-05-05 10:00:00'),
        ( 5, 'C2', -200, TIMESTAMP '2026-05-20 10:00:00'),
        ( 6, 'C3',   60, TIMESTAMP '2026-05-09 10:00:00'),
        ( 7, 'C3',  100, TIMESTAMP '2026-05-06 10:00:00'),
        ( 8, 'C3', -100, TIMESTAMP '2026-05-06 15:00:00'),
        ( 9, 'C3',  450, TIMESTAMP '2026-05-04 10:00:00'),
        (10, 'C4',  100, TIMESTAMP '2026-05-02 10:00:00'),
        (11, 'C4',  200, TIMESTAMP '2026-05-07 10:00:00'),
        (12, 'C5',  600, TIMESTAMP '2026-05-08 10:00:00'),
        (13, 'C5', -200, TIMESTAMP '2026-05-10 10:00:00'),
        (14, 'C5',  150, TIMESTAMP '2026-05-14 10:00:00'),
        (15, 'C3',  -10, TIMESTAMP '2026-05-12 10:00:00'),
        (16, 'C5',  -20, TIMESTAMP '2026-05-11 10:00:00')
""")

# COMMAND ----------

for table, rows in {"products": 8, "sales": 11, "orders": 9, "payments": 16}.items():
    found = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    assert found == rows, f"{CATALOG}.{SCHEMA}.{table} has {found} rows instead of {rows}. Run the set-up cells again."

# COMMAND ----------

# What the interviewer says, per exercise. In "worth_asking" and "added": the answer, and what a wrong guess gives.
TASKS = {
    1: {
        "deliver": "One row per product that is in the top two of its category, with its revenue.",
        "columns": "category, product_id, revenue",
        "worth_asking": [
            ("Best by money or by pieces?",
             "By money paid.",
             "By pieces, P4 wins Home with 90 dollars, and P5, the best in Office, is gone."),
            ("Two products share second place. Do you want both?",
             "Yes.",
             "Your list has 5 rows, because one of the two is dropped."),
            ("What about a category with only one product?",
             "Show it.",
             "Your list has 5 rows, because Garden is missing."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only one row per product, with its revenue. Say: \"First the money per product. The ranking comes after that.\"",
        "good_answers": [
            "Then I compare single sales, not products. In Home, P3 comes first with its one sale of 250, and P1 keeps only one of its two sales, 228 of 400. P2 is gone. So first one row per product, then the ranking.",
            "Then those two are my two best, and I'd ask whether you want a third row for the next one. The rule for ties belongs in the report, so that nobody has to guess.",
            "I sort in the query that opens the list, not only when I save it. The last column I sort by is unique, such as the product id. Without it, two products with the same revenue can change places. I keep the product id out of the ranking itself, because there it would break the tie and one of the two would drop out.",
        ],
        "other_number": "Finance lists P6 first in Office, with 550. For which products does finance have a different revenue than you?",
        "hand_in": "one row for each product where the two revenues differ, even if it isn't on your list. Columns: product_id, difference (finance's revenue minus yours)",
    },
    2: {
        "deliver": "One row per day, with the sales and the change from the day before in dollars.",
        "columns": "day, revenue, change",
        "worth_asking": [
            ("Do you want to see days without orders?",
             "Yes, with 0.",
             "Your table has 7 rows, and 4 May and 8 May show -50, although both days are gains."),
            ("What do I show for the first day?",
             "There is nothing to compare it with, so leave the change empty.",
             "1 May looks like a gain of 150."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only a list of the ten days, without sales. Say: \"First I need a row for every day. Then I add the sales, and the comparison comes last.\"",
        "good_answers": [
            "Only when every day has a row. So I make the ten days first and add the sales to them. Without the empty days, 4 May is compared with 2 May and shows -50 instead of +150.",
            "Not after I've added up per day: ten years are about 3,650 rows. If I compared before adding up, every single order would go into one Spark task, and that doesn't work for a big table.",
            "The sales of 3 May, and the change of 3 May and of 4 May. So a nightly job recalculates every day that got new orders, and the day after it.",
        ],
        "other_number": "Finance says an average day brings 200. What is your number, and what is behind the gap?",
        "hand_in": "two rows, one with finance's average and one with yours. Columns: average_day, days (how many days that average is taken over)",
    },
    3: {
        "deliver": "One row per customer who has reached gold, with the first day they had it.",
        "columns": "customer_id, gold_since (a date)",
        "worth_asking": [
            ("Are the negative amounts refunds, and do they count?",
             "Yes, they are refunds, and they count.",
             "Your list shows C3 with 6 May instead of 9 May."),
            ("Is exactly 500 enough?",
             "Yes.",
             "Your list has 2 customers. C1 and C2 are missing."),
            ("Can they lose gold again?",
             "No, gold stays.",
             "You find this one out yourself in Checkpoint 5."),
            ("And customers who never got there?",
             "They are not on the list.",
             "Your list has a fifth row for C4, without a date."),
        ],
        "added": [
            ("We look at the balance at the end of each day.",
             "If you add up payment by payment, C3 gets gold on 6 May, for only five hours."),
        ],
        "hint": "Write a smaller query first: only one row per customer and day, with that day's payments and refunds added up. Say: \"I start with the balance at the end of each day. From there I look for the first day with 500.\"",
        "good_answers": [
            "When I add up per day. Gold is decided at the end of the day, and by then C3 had got 100 back and was at 450. If I added up payment by payment, C3 would get gold three days too early.",
            "No. Gold never goes away, so I store the date once. For the others I keep the balance and add yesterday's payments.",
            "Not if it picks payments by paid_at. So I pick the ones that arrived since the last run. Then I recalculate those customers from all their payments, even if they already have gold, because a late payment or refund can move the date.",
        ],
        "other_number": "Finance has 3 gold customers. Which customers are behind the gap?",
        "hand_in": "one row per customer. Columns: customer_id, balance",
    },
}

# Printed when a checkpoint is passed.
AFTERWARDS = {
    "Checkpoint 2": "The reason: finance multiplies the pieces by today's list price, and some of them were sold at a discount. In Office that is enough to put another product first. You are right, because the interviewer asked for the money paid.",
    "Checkpoint 3": "The reason: finance divides by the days that had orders, and you divide by all days. Both are right. To say what a day with orders brings in, take finance's number. To plan the month, take yours. Give the column a name that says which days count.",
    "Checkpoint 4": "If gold really ended there, I'd need one row per gold period, with its first and last day. C5 loses gold on 10 May and gets it back on 14 May, so C5 would have two rows.",
    "Checkpoint 5": "The reason: finance looks at today's balance. C2 reached gold but got money back later, so finance leaves C2 out. You are right, because gold stays.",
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
        show(f"Pass the check of Exercise {task} first, then run this cell again.")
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
        show(f"Pass the check of Exercise {task} first, then run this cell again.")
        return
    t = TASKS[task]
    show(t["other_number_extra_row"] if DONE[f"Exercise {task}"]["extra_row"] else t["other_number"])
    show(f"Hand in: {t['hand_in']}")
