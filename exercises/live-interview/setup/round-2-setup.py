# Databricks notebook source
# COMMAND ----------
# MAGIC %md
# MAGIC ### Setup: Live interview round 2
# MAGIC The round runs this notebook for you with `%run`. Leave it closed until you're done: it holds the interviewer's answers.

# COMMAND ----------

CATALOG = "db_code"
SCHEMA = "live_interview_round_2"
BASE_SCHEMA = "live_interview"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# Exercise 1: 8 customers
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.customers (customer_id STRING)")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.customers VALUES
        ('C1'), ('C2'), ('C3'), ('C4'), ('C5'), ('C6'), ('C7'), ('C8')
""")

# Exercise 1: 10 orders from November 2025 to June 2026
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.orders
        (order_id STRING, customer_id STRING, status STRING, order_date DATE)
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.orders VALUES
        ('O1',  'C1', 'completed', DATE '2026-05-10'),
        ('O2',  'C2', 'completed', DATE '2026-02-14'),
        ('O3',  'C2', 'completed', DATE '2025-11-02'),
        ('O4',  'C3', 'cancelled', DATE '2026-05-22'),
        ('O5',  'C6', 'completed', DATE '2026-04-01'),
        ('O6',  'C7', 'completed', DATE '2026-02-14'),
        ('O7',  'C8', 'completed', DATE '2026-03-31'),
        ('O8',  'C8', 'completed', DATE '2026-06-12'),
        ('O9',  NULL, 'completed', DATE '2026-05-30'),
        ('O10', 'C3', 'completed', DATE '2026-02-20')
""")

# COMMAND ----------

# Exercise 2: 5 products
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.products (product_id STRING, category STRING)")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.products VALUES
        ('P1', 'Home'),
        ('P2', 'Home'),
        ('P3', 'Office'),
        ('P4', 'Office'),
        ('P5', NULL)
""")

# Exercise 2: 5 orders with their total
spark.sql(f"CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.order_totals (order_id STRING, order_total DECIMAL(10,2))")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.order_totals VALUES
        ('O1', 270),
        ('O2', 114),
        ('O3', 160),
        ('O4', 215),
        ('O5',  50)
""")

# Exercise 2: 7 order lines
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.order_lines
        (order_id STRING, product_id STRING, quantity INT, unit_price DECIMAL(10,2))
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.order_lines VALUES
        ('O1', 'P1', 2,  30),
        ('O1', 'P3', 1, 200),
        ('O2', 'P2', 1,  90),
        ('O2', 'P5', 3,   8),
        ('O3', 'P4', 2,  75),
        ('O4', 'P3', 1, 180),
        ('O4', 'P1', 1,  30)
""")

# COMMAND ----------

# Exercise 3: 10 orders
spark.sql(f"""
    CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.store_orders
        (order_id STRING, store_id STRING, customer_id STRING, amount DECIMAL(10,2))
""")
spark.sql(f"""
    INSERT INTO {CATALOG}.{SCHEMA}.store_orders VALUES
        ('O1',  'S1', 'C1',  20),
        ('O2',  'S1', 'C2',  30),
        ('O3',  'S1', 'C1',  10),
        ('O4',  'S1', 'C3',  40),
        ('O5',  'S2', 'C1', 100),
        ('O6',  'S2', 'C4', 140),
        ('O7',  NULL, 'C2',  15),
        ('O8',  NULL, 'C5',  25),
        ('O9',  NULL, 'C4',  20),
        ('O10', NULL, 'C1',  20)
""")

# COMMAND ----------

for table, rows in {"customers": 8, "orders": 10, "products": 5, "order_totals": 5, "order_lines": 7, "store_orders": 10}.items():
    found = spark.table(f"{CATALOG}.{SCHEMA}.{table}").count()
    assert found == rows, f"{CATALOG}.{SCHEMA}.{table} has {found} rows instead of {rows}. Run the set-up cells again."

# COMMAND ----------

# What the interviewer says, per exercise. "worth_asking" and "added" hold the answer and what you get with a wrong guess.
TASKS = {
    1: {
        "deliver": "One row per lost customer, with the date of their last order.",
        "columns": "customer_id, last_order_date (the last order that wasn't cancelled, empty when there never was one)",
        "worth_asking": [
            ("How long without an order makes a customer lost?",
             "No order since 1 April 2026. An order on 1 April still counts as buying.",
             "With 30 days you get 7 customers. With a year you get 2."),
            ("Somebody who signed up and never bought: on the list?",
             "Yes.",
             "You find this number yourself in Checkpoint 1."),
            ("Does a cancelled order count as buying?",
             "No.",
             "If you count cancelled orders too, you get 4 customers."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only the customers who did buy since 1 April. Say: \"I start with all customers and take away those who still buy.\"",
        "good_answers": [
            "An empty list, without an error. One of those orders has no customer, and NOT IN is never true once an empty value is in the list. NOT EXISTS or a left join doesn't have that problem.",
            "I read only three columns of the orders: customer, status and order date. Only the recent orders decide who is on the list. 1 April was the date for 30 June, so for a daily list I'd ask for a rule, such as three months, and work the date out from today's.\nBut the last order date makes me read the whole history. So I'd keep that date in the customer table. When an order is cancelled later, I'd work it out again for that customer.",
            "The customers who bought since April and the customers on my list must add up to all customers. Nobody may be in both.",
        ],
        "other_number": "Finance has 3 lost customers. Who is on their list? Rebuild it with a query.",
        "hand_in": "one row per customer on finance's list. Column: customer_id",
    },
    2: {
        "deliver": "One row per category, with what customers paid for its products.",
        "columns": "category, revenue",
        "worth_asking": [
            ("Is revenue the order total, or what was paid for the products?",
             "What was paid for the products: quantity times price on the order line.",
             "With the order total joined to the lines, the result adds up to 1,358 instead of 734."),
            ("One product has no category. What do I do with it?",
             "I haven't thought about it. You decide and tell me. (Say your rule aloud and write it as a comment in your query. If you leave the product out of the table, write its revenue into left_out.)",
             "24 is missing. Your categories add up to 710, and nobody knows why."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only one row per order line, with its amount and its category. Say: \"I stay with the order lines, because only they know the product.\"",
        "good_answers": [
            "I add up the same amount before and after the join. If the sum changes, the join repeated or lost rows, and I count the rows per order to see which.",
            "I compare the shuffles: how many there are, and how many rows go through them. Fewer rows going into the join isn't enough.\nA small products table is usually broadcast, so the order lines aren't shuffled for the join. Then adding up first can even add a shuffle. It can pay off when products is too big to broadcast.\nI look at the time last, because it changes from run to run.",
        ],
        "other_number": "Finance has a revenue of 809. Add the product you left out to your own total, then compare. Which orders are behind the gap?",
        "other_number_extra_row": "Finance has a revenue of 809. Which orders are behind the gap?",
        "hand_in": "one row per order. Columns: order_id, gap (how much more finance has for this order than you)",
    },
    3: {
        "deliver": "One row per store and one for the company, each with the number of customers and the average order.",
        "columns": "store (\"all stores\" in the line for the company), customers, avg_order",
        "worth_asking": [
            ("Somebody buys in two stores. Do they count twice?",
             "Once in each store, once in the total.",
             "You find this number yourself in Checkpoint 5."),
            ("Some orders have no store. What are they?",
             "Online orders. Show them as \"online\", in a line of their own.",
             "Without them, the company line shows 4 customers and an average of 56.67."),
            ("Average per order, or per customer?",
             "Per order.",
             "Per customer, the company line shows an average of 84.00."),
        ],
        "added": [],
        "hint": "Write a smaller query first: only the store lines. Then write the company line as a query of its own. Say: \"I count the company line from the orders themselves.\"",
        "good_answers": [
            "If I let ROLLUP add the company line, that line and the online orders both come back without a store. So I name the online orders before I group. Then the company line is the only one without a store. GROUPING(store_id) would tell me as well: it is 1 only in the company line.",
            "Counting different customers exactly means moving a lot of data. So I'd ask whether a few percent off is fine. If it is, approx_count_distinct is much cheaper.\nIf they want the number for any period, I'd save a sketch per store and day, a small summary of the customers (hll_sketch_agg). I can merge the sketches of several days. Counts of customers can't be added up.",
        ],
        "other_number": "Finance has 9 customers and an average order of 55.00 for the whole company. Which customers are behind the gap of 4?",
        "hand_in": "one row per customer. Columns: customer_id, places (in how many places they bought, online is one place)",
    },
}

# Printed when a checkpoint is passed.
AFTERWARDS = {
    "Checkpoint 1": "The reason: finance starts from the orders, so somebody who never bought can't be on their list. If you hadn't asked about those customers, you'd have 3 too.\nYou are right, because sales wants the people who never bought as well. But winning somebody back is a different conversation from a first sale. So send one list with the last order date and let sales split it.",
    "Checkpoint 2": "The reason: finance adds up the order totals. Some totals include shipping, and one order has a total but no products in it: a gift card.\nBoth numbers are right. Finance counts all the money that came in, and you count what was paid for products. Say that, and tell the interviewer about the two parts of the gap.",
    "Checkpoint 5": "The reason: finance added up the lines of the stores and online, and took the average of the three averages. Whoever buys in several places is in several lines. If you hadn't asked about that, you'd have 9 customers too.\nYou are right. You can add up money and numbers of orders, but not averages or counts of distinct customers. For an average, keep the sum and the count. For customers, count again from the orders.",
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
