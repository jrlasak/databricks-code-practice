# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC ### Setup: Live interview round 1
# MAGIC The round runs this notebook for you with `%run`. Leave it closed until you're done: it holds the interviewer's answers.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_1"
BASE_SCHEMA = "live_interview"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# Exercise 1: 5 customers in 4 regions
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.customers (customer_id STRING, region STRING)")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.customers VALUES
        ('C1', 'North'),
        ('C2', 'North'),
        ('C3', 'South'),
        ('C4', 'West'),
        ('C5', 'East')
""")

# Exercise 1: 11 orders from the end of February to the start of April
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.orders
        (order_id STRING, customer_id STRING, amount DECIMAL(10,2), status STRING, order_date DATE)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.orders VALUES
        ('O1',  'C1', 120, 'completed', DATE '2026-03-02'),
        ('O2',  'C1',  80, 'shipped',   DATE '2026-03-31'),
        ('O3',  'C2', 200, 'completed', DATE '2026-03-11'),
        ('O4',  'C2',  90, 'cancelled', DATE '2026-03-12'),
        ('O5',  'C3', 150, 'completed', DATE '2026-03-01'),
        ('O6',  'C3',  50, 'completed', DATE '2026-03-20'),
        ('O7',  'C4', 260, 'shipped',   DATE '2026-03-18'),
        ('O8',  'C5',  70, 'completed', DATE '2026-02-27'),
        ('O9',  NULL,  60, 'completed', DATE '2026-03-09'),
        ('O10', 'C9',  40, 'completed', DATE '2026-03-15'),
        ('O11', 'C3',  35, 'completed', DATE '2026-04-01')
""")

# COMMAND ----------

# Exercise 2: 15 changes from 30 April to 6 May
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.order_changes
        (change_id INT, order_id STRING, status STRING, amount DECIMAL(10,2), updated_at TIMESTAMP)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.order_changes VALUES
        ( 1, 'A1', 'placed',    100, TIMESTAMP '2026-05-01 09:00:00'),
        ( 2, 'A2', 'placed',     80, TIMESTAMP '2026-05-01 10:00:00'),
        ( 3, 'A1', 'shipped',   100, TIMESTAMP '2026-05-01 17:00:00'),
        ( 4, 'A3', 'placed',     50, TIMESTAMP '2026-05-02 11:00:00'),
        ( 5, 'A2', 'shipped',    80, TIMESTAMP '2026-05-03 08:00:00'),
        ( 6, 'A2', 'delivered',  80, TIMESTAMP '2026-05-03 08:00:00'),
        ( 7, 'A4', 'placed',    120, TIMESTAMP '2026-05-03 09:00:00'),
        ( 8, 'A4', 'cancelled', 120, TIMESTAMP '2026-05-03 12:00:00'),
        ( 9, 'A5', 'placed',    200, TIMESTAMP '2026-05-04 09:00:00'),
        (10, 'A5', 'placed',    240, TIMESTAMP '2026-05-04 15:00:00'),
        (11, 'A6', 'placed',     60, TIMESTAMP '2026-04-30 08:00:00'),
        (12, 'A6', 'delivered',  60, TIMESTAMP '2026-05-05 08:00:00'),
        (13, 'A6', 'shipped',    60, TIMESTAMP '2026-05-02 08:00:00'),
        (14, 'A7', 'placed',     90, TIMESTAMP '2026-05-05 09:00:00'),
        (15, 'A7', 'shipped',    90, TIMESTAMP '2026-05-06 09:00:00')
""")

# COMMAND ----------

# Exercise 3: 13 sign-ups from 1 April to 6 May
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.signups
        (signup_id INT, email STRING, wants_mail BOOLEAN, signed_up_at TIMESTAMP)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.signups VALUES
        ( 1, 'Ana@mail.com ', false, TIMESTAMP '2026-05-02 09:00:00'),
        ( 2, 'ana@mail.com',  true,  TIMESTAMP '2026-04-01 09:00:00'),
        ( 3, 'ben@mail.com',  true,  TIMESTAMP '2026-04-02 09:00:00'),
        ( 4, 'BEN@mail.com',  true,  TIMESTAMP '2026-04-20 09:00:00'),
        ( 5, 'cleo@mail.com', false, TIMESTAMP '2026-04-03 09:00:00'),
        ( 6, 'cleo@mail.com', true,  TIMESTAMP '2026-05-06 09:00:00'),
        ( 7, '',              true,  TIMESTAMP '2026-04-04 09:00:00'),
        ( 8, NULL,            true,  TIMESTAMP '2026-04-05 09:00:00'),
        ( 9, '  ',            true,  TIMESTAMP '2026-04-06 09:00:00'),
        (10, 'dan@mail.com',  true,  TIMESTAMP '2026-04-07 09:00:00'),
        (11, ' eva@mail.com', true,  TIMESTAMP '2026-04-08 09:00:00'),
        (12, 'finn@mail.com', true,  TIMESTAMP '2026-04-09 09:00:00'),
        (13, 'finn@mail.com', false, TIMESTAMP '2026-04-09 09:00:00')
""")

# COMMAND ----------

for table, rows in {"customers": 5, "orders": 11, "order_changes": 15, "signups": 13}.items():
    found = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    assert found == rows, f"{CATALOG}.{SCHEMA}.{table} has {found} rows instead of {rows}. Run the set-up cells again."

# COMMAND ----------

# What the interviewer says, per exercise. In "worth_asking" and "added": the answer, and what a wrong guess gives.
TASKS = {
    1: {
        "deliver": "One row per region, with the sales of March.",
        "columns": "region, revenue",
        "worth_asking": [
            ("Should I count cancelled orders as sales?",
             "No. Every other order is a sale, shipped ones too.",
             "If you count cancelled orders too, North shows 490. If you count only completed ones, North shows 320 and West 0."),
            ("Do you want to see regions with no sales?",
             "Yes, with 0.",
             "East is missing."),
            ("What about orders that fit no region?",
             "I haven't thought about it. You decide and tell me. (Say your rule aloud and write it as a comment in your query.)",
             "This one comes back in Checkpoint 2."),
        ],
        "added": [],
        "hint": "Write a smaller query first: every region, with its March orders next to it. Say: \"I start with the regions, so none can get lost, and then look at which orders belong to each.\"",
        "good_answers": [
            "East disappears. Its only order is from February, so the filter drops that row, and no other row is left for East. I filter the orders before the join, or in the join condition.",
            "I filter on the date column itself: from 1 March on, and before 1 April. Then Databricks can skip the files without March orders. In the query profile I check how many files it read. Skipping only helps if orders of the same days sit in the same files. So if most queries filter on the date, I'd use liquid clustering on that column.",
        ],
        "other_number": "Finance has 960 for March. Which orders are behind the gap?",
        "other_number_extra_row": "Finance has 960 for March, so you already match. Which orders are in your extra row, and what is wrong with them?",
        "hand_in": "one row per order. Column: order_id",
    },
    2: {
        "deliver": "One row with two numbers: how many orders are open now, and their value.",
        "columns": "open_orders, open_value",
        "worth_asking": [
            ("Is one row an order, or a change to an order?",
             "A change.",
             "Counting rows gives 12 open orders, worth 1,270."),
            ("Which statuses count as open?",
             "Placed and shipped. Delivered and cancelled are closed.",
             "If you count only placed, you get 2 orders, worth 290."),
            ("If the amount changed, which one counts?",
             "The latest.",
             "With the first amount the value is 440."),
        ],
        "added": [
            ("Two changes of an order can have the same time. Then the higher change number is the later one.",
             "The other way round you get 5 orders, worth 560."),
        ],
        "hint": "Write a smaller query first: only the latest change of each order. Say: \"First I want one row per order. Then I decide what is open.\"",
        "good_answers": [
            "A2 was shipped and delivered at the same time. RANK gives both changes a 1, so A2 still counts as open and I report 5 orders. ROW_NUMBER gives only one of them a 1, but which one is chance. That's why I also sort by the change number.",
            "I keep a second table with one row per order, and I MERGE only the new changes into it. The dashboard reads that table. I keep the table with all changes too, for questions about an earlier day.\nIf they ask more: before the MERGE I keep only the newest change per order in the batch, by time and then by change number. Without that step, MERGE stops with an error when two changes want to update the same order, and it adds a new order twice. I also update a row only when the incoming change is newer, by the same rule.",
        ],
        "other_number": "Finance counts 7 open orders. Which orders are behind the gap?",
        "hand_in": "one row per order. Column: order_id",
    },
    3: {
        "deliver": "One row per person who gets the mail, with the email and the sign-up that counts.",
        "columns": "email (small letters, no spaces around it), signup_id (of the sign-up that counts)",
        "worth_asking": [
            ("Is the same email in capitals the same person?",
             "Yes, and spaces around it don't matter either.",
             "You mail 6 addresses: Ben gets it twice, and Ana gets it although she said no."),
            ("Somebody signed up twice and changed their mind. Which one counts?",
             "The newest, also for whether they want mail.",
             "You mail 6 people, and two of them said no."),
            ("What about sign-ups without an email?",
             "Leave them out, also when there are only spaces.",
             "Your list has 6 rows, two of them without an address."),
        ],
        "added": [
            ("Two sign-ups can have the same time. Then the higher sign-up number counts.",
             "The other way round you mail 5 people, and one of them said no."),
        ],
        "hint": "Write a smaller query first: only the cleaned email next to the raw one. Look at which rows are now the same person. Say: \"First I make sure one person has one email. Then I pick the sign-up that counts.\"",
        "good_answers": [
            "Then every spelling has a newest sign-up of its own. Ben gets the mail twice, and Ana gets it although she said no, because the email is spelled differently in her \"no\" and her \"yes\". So I clean first: each person needs one email before I can say which sign-up is their newest.",
            "Mailing somebody who said no. They told us not to, so it costs trust and can be a legal problem. Somebody left out still gets the next mail, so when I can't tell, I leave the person out.",
            "I compare a slow run with one from before: the rows and the time of each step. On serverless or a SQL warehouse I use the query profile for that, on a classic cluster the Spark UI. If a step has more rows than before, I find out where they came from. If one task runs much longer than the others (in the Spark UI, under Stages), I look for an email with far more rows than the rest. It can't be the empty one, because I removed those first.",
        ],
        "other_number": "The mail tool has 7 contacts for tomorrow. It only takes sign-ups that want mail and have an address. Which sign-ups are behind the gap?",
        "hand_in": "one row per sign-up. Column: signup_id",
    },
}

# Printed when a checkpoint is passed.
AFTERWARDS = {
    "Checkpoint 2": "The reason: these orders fit no region. One has no customer, the other has a customer who isn't in customers. Finance counts every sale, so they are in its 960. A list per region can leave them out or show them in a row of their own. Both are right, as long as you tell the interviewer about the 100.",
    "Checkpoint 3": "Yes, it can still change. If a change from Friday arrives late, the number goes up or down. My number is right for the changes that are in the table now, so I also say when I calculated it.",
    "Checkpoint 4": "The reason: finance counts every order that was open at some time, and these are closed by now. You are right, because the question was which orders are still open.",
    "Checkpoint 5": "The reason: the mail tool looks at each sign-up alone. It keeps two spellings of Ben as two people. Ana and Finn each have one sign-up with a yes and one with a no, and it sees only the yes. You are right.",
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
