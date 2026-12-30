# Databricks notebook source
# MAGIC %md
# MAGIC # Check your notebook
# MAGIC The `deliveries` field says how many nights the check plays. With `1` it tells you whether Objectives 1 and 2 hold so far. The lab is done when everything passes with `3`.
# MAGIC
# MAGIC **The first time you open this notebook:**
# MAGIC
# MAGIC 1. Run only the first code cell below. The `deliveries` field appears at the top, set to `3`.
# MAGIC 2. Choose `1` there.
# MAGIC 3. Choose **Run all**.
# MAGIC
# MAGIC From then on, pick the number and choose **Run all**. **You find the result at the very end**, under "The result".
# MAGIC
# MAGIC **It empties everything first:** the landing folders, the schema `billing` and `STATE_PATH`. So repairing a table by hand does not help. Your code stays as it is.
# MAGIC
# MAGIC Then it plays the nights through `01_Your_Solution`. For each delivery it lands the files, runs your notebook twice and looks at your tables after both runs. Delivery 3 starts with an extra run that the check stops halfway on purpose. With `3` that makes seven runs.
# MAGIC
# MAGIC When something does not hold, the check ends after that delivery and leaves your tables as they are. It names the table, the delivery, what it found and what it expected.

# COMMAND ----------

# How many deliveries the check plays
dbutils.widgets.dropdown("deliveries", "3", ["1", "2", "3"])

# COMMAND ----------

# MAGIC %run ./variables

# COMMAND ----------

# MAGIC %run ./data_generator

# COMMAND ----------

# MAGIC %md
# MAGIC ## What the tables should hold
# MAGIC The check compares your tables with these numbers, one for each delivery.

# COMMAND ----------

last_delivery = int(dbutils.widgets.get("deliveries"))

EXPECTED = {
    "bronze rows": {1: 180_000, 2: 320_000, 3: 448_000},
    "events": {1: 176_400, 2: 296_400, 3: 416_400},
    "credits": {1: 900, 2: 1_500},
    "cents": {1: 20_848_884, 2: 34_937_499, 3: 49_081_528},
}
# For the change request, voided events left out
EXPECTED_VOIDS = {
    "voided events": {1: 0, 2: 300, 3: 900},
    "cents": {1: 20_848_884, 2: 34_901_718, 3: 48_974_309},
    "gold rows": {1: 1_200, 2: 1_600, 3: 2_000},
}
SILVER_COLUMNS = {"event_id": "string", "account_id": "string", "meter": "string", "entry_type": "string",
                  "quantity": "bigint", "unit_price_cents": "bigint", "usage_date": "date", "sent_at": "timestamp"}
BRONZE_COLUMNS = {**SILVER_COLUMNS, "source_file": "string"}
GOLD_COLUMNS = {"account_id": "string", "usage_date": "date", "events": "bigint", "amount_cents": "bigint"}
CHANGE = "Change request"

# COMMAND ----------

# MAGIC %md
# MAGIC ## How it checks
# MAGIC These functions do the comparing. There is nothing to change here.

# COMMAND ----------

failures = []       # (objective, delivery, message)
finished = set()    # (objective, delivery) checked after both runs
gold_lines = []     # the totals for the report


def label(objective):
    return objective if objective == CHANGE else f"Objective {objective}"


def fail(objective, delivery, run, message):
    """Keeps the first failure of an objective in a delivery."""
    if not any(f[:2] == (objective, delivery) for f in failures):
        failures.append((objective, delivery, f"{label(objective)}, delivery {delivery}, run {run}: {message}"))


def number(value):
    return int(value or 0)


def wrong_columns(table, wanted):
    """Names the columns that are missing or have another type."""
    have = {name.lower(): kind for name, kind in spark.table(table).dtypes}
    wrong = [f"{name} {kind.upper()} ({have[name] if name in have else 'missing'})"
             for name, kind in wanted.items() if have.get(name) != kind]
    return f"these columns are missing or have another type: {', '.join(wrong)}." if wrong else ""


def change_started():
    return (spark.catalog.tableExists(GOLD_TABLE)
            and "voided_events" in [name.lower() for name, _ in spark.table(GOLD_TABLE).dtypes])


def not_voided(alias, changed):
    """With the change request, voided events do not count."""
    return f"NOT EXISTS (SELECT 1 FROM voids_landed v WHERE v.event_id = {alias}.event_id)" if changed else "true"


def check_bronze(delivery, run):
    expected = EXPECTED["bronze rows"][delivery]
    rows = spark.table(BRONZE_TABLE).count() if spark.catalog.tableExists(BRONZE_TABLE) else 0
    print(f"bronze_usage after delivery {delivery}, run {run}: {rows} (expect {expected})")
    if rows == 0:
        fail(1, delivery, run, "bronze_usage is missing or has no rows. Is everything your load remembers under STATE_PATH? "
             "The check cannot clear a checkpoint anywhere else, and that one still says the files were read.")
    elif wrong_columns(BRONZE_TABLE, BRONZE_COLUMNS):
        fail(1, delivery, run, f"bronze_usage: {wrong_columns(BRONZE_TABLE, BRONZE_COLUMNS)}")
    elif rows != expected:
        fail(1, delivery, run, f"bronze_usage has {rows} rows, expected {expected}.")
    elif spark.table(BRONZE_TABLE).where("source_file IS NULL OR source_file LIKE '%/%'").limit(1).count():
        fail(1, delivery, run, "source_file in bronze_usage is empty or holds a path. Expected only the name, like usage_2026-03-02_1.parquet.")


def check_silver(delivery, run, changed):
    """Objective 2 on silver. Returns the numbers the other checks need, or None."""
    if not spark.catalog.tableExists(SILVER_TABLE):
        for objective in (2, 3, 4):
            fail(objective, delivery, run, "silver_usage is not there.")
        return None
    problem = wrong_columns(SILVER_TABLE, SILVER_COLUMNS)
    if problem:
        fail(2, delivery, run, f"silver_usage: {problem}")
        return None
    spark.sql(f"SELECT s.* FROM {SILVER_TABLE} s WHERE {not_voided('s', changed)}").createOrReplaceTempView("silver_checked")
    silver = spark.sql("""
        SELECT COUNT(*) AS all_rows, COUNT(DISTINCT event_id) AS events,
               COUNT(DISTINCT CASE WHEN account_id IS NOT NULL THEN event_id END) AS events_with_account,
               COUNT_IF(account_id IS NULL) AS no_account, COUNT_IF(entry_type = 'credit') AS credits,
               SUM(quantity * unit_price_cents) AS cents
        FROM silver_checked
    """).first()
    expected = EXPECTED["events"][delivery] - (EXPECTED_VOIDS["voided events"][delivery] if changed else 0)
    if delivery < 3 and silver["all_rows"] != expected:
        fail(2, delivery, run, f"silver_usage has {silver['all_rows']} rows, expected {expected}.")
    elif silver["all_rows"] != silver["events"]:
        fail(2, delivery, run, f"silver_usage has {silver['all_rows']} rows for {silver['events']} events, expected one row for each.")
    elif silver["no_account"]:
        fail(2, delivery, run, f"silver_usage has {silver['no_account']} rows without an account_id, expected 0.")
    elif delivery < 3 and silver["credits"] != EXPECTED["credits"][delivery]:
        fail(2, delivery, run, f"silver_usage has {silver['credits']} rows of the type credit, expected {EXPECTED['credits'][delivery]}.")
    return silver


def wrong_day(delivery):
    """One account and day with a wrong number, as gold_daily_charges has it. None when every day is right."""
    day_numbers(delivery).createOrReplaceTempView("days_to_check")
    wrong = spark.sql(f"""
        SELECT COALESCE(d.account_id, g.account_id) AS account_id, COALESCE(d.usage_date, g.usage_date) AS usage_date,
               g.usage_date AS found, g.events, g.amount_cents, g.voided_events
        FROM days_to_check d
        FULL OUTER JOIN {GOLD_TABLE} g ON d.account_id = g.account_id AND d.usage_date = g.usage_date
        WHERE d.events IS DISTINCT FROM g.events OR d.amount_cents IS DISTINCT FROM g.amount_cents
           OR d.voided_events IS DISTINCT FROM COALESCE(g.voided_events, 0)
        ORDER BY 1, 2
        LIMIT 1
    """).first()
    if not wrong:
        return None
    day = f"{wrong['account_id']} on {wrong['usage_date']}"
    if not wrong["found"]:
        return f"One account and day to look at: {day} is not in gold_daily_charges."
    return (f"One account and day to look at: {day} has events {wrong['events']}, amount_cents {wrong['amount_cents']} "
            f"and voided_events {wrong['voided_events']} in gold_daily_charges.")


def check_gold(delivery, run, silver, changed):
    """Objective 2 on gold, or the change request once its column is there."""
    totals = EXPECTED_VOIDS["cents"] if changed else EXPECTED["cents"]
    name = f"Gold total after delivery {delivery}, run {run}"
    if not spark.catalog.tableExists(GOLD_TABLE):
        gold_lines.append(f"{name}: no table")
        if silver:
            fail(2, delivery, run, "gold_daily_charges is not there.")
        return
    problem = wrong_columns(GOLD_TABLE, GOLD_COLUMNS)
    if problem:
        gold_lines.append(f"{name}: the columns are not right")
        fail(2, delivery, run, f"gold_daily_charges: {problem}")
        return
    gold = spark.sql(f"SELECT COUNT(*) AS all_rows, SUM(events) AS events, SUM(amount_cents) AS cents FROM {GOLD_TABLE}").first()
    cents = number(gold["cents"])
    gold_lines.append(f"{name}: {cents} (expect {totals[delivery]})")
    if not changed:
        if silver and cents != number(silver["cents"]):
            fail(2, delivery, run, f"the total of gold_daily_charges is {cents} cents, and the total of silver_usage is {number(silver['cents'])}.")
        return
    problem = wrong_columns(GOLD_TABLE, {"voided_events": "bigint"})
    if problem:
        fail(CHANGE, delivery, run, f"gold_daily_charges: {problem}")
        return
    voided = number(spark.sql(f"SELECT SUM(voided_events) AS voided FROM {GOLD_TABLE}").first()["voided"])
    events = EXPECTED["events"][delivery] - EXPECTED_VOIDS["voided events"][delivery]
    day = wrong_day(delivery)
    for what, have, want in (("the total of gold_daily_charges in cents", cents, totals[delivery]),
                             ("the sum of voided_events", voided, EXPECTED_VOIDS["voided events"][delivery]),
                             ("the sum of events", number(gold["events"]), events),
                             ("the number of rows in gold_daily_charges", gold["all_rows"], EXPECTED_VOIDS["gold rows"][delivery])):
        if have != want:
            fail(CHANGE, delivery, run, f"{what} is {have}, expected {want}. {day or ''}".strip())
    if day:
        fail(CHANGE, delivery, run, f"the totals are right, but not every account and day. {day}")
    finished.add((CHANGE, delivery))


def check_events(objective, delivery, run, groups, silver, changed):
    """Names one event with the wrong quantity."""
    event_group(*groups).createOrReplaceTempView("events_to_check")
    wrong = spark.sql(f"""
        SELECT e.event_id, s.event_id AS found, s.quantity
        FROM events_to_check e
        LEFT JOIN (SELECT DISTINCT event_id, quantity FROM silver_checked WHERE account_id IS NOT NULL) s
          ON e.event_id = s.event_id
        WHERE {not_voided('e', changed)} AND s.quantity IS DISTINCT FROM e.quantity
        ORDER BY e.event_id, s.quantity
        LIMIT 1
    """).first()
    have = number(silver["cents"])
    want = (EXPECTED_VOIDS if changed else EXPECTED)["cents"][delivery]
    if wrong:
        message = f"the total of silver_usage is {have} cents, expected {want}. " if have != want else ""
        state = f"quantity {wrong['quantity']} in silver_usage" if wrong["found"] else "is not in silver_usage"
        fail(objective, delivery, run, f"{message}One event to look at: {wrong['event_id']}{', ' if wrong['found'] else ' '}{state}.")


def check_sent_at(delivery, run):
    """quantity and sent_at in silver have to come from the same row of the files."""
    wrong = spark.sql(f"""
        SELECT s.event_id
        FROM silver_checked s
        JOIN (SELECT event_id, MAX(sent_at) AS sent_at FROM {BRONZE_TABLE} GROUP BY event_id) b
          ON s.event_id = b.event_id
        WHERE s.sent_at IS DISTINCT FROM b.sent_at
        ORDER BY s.event_id
        LIMIT 1
    """).first()
    if wrong:
        fail(3, delivery, run, f"sent_at in silver_usage does not come from the same row of the files as quantity. One event to look at: {wrong['event_id']}.")


def check_tables(delivery, run):
    """All checks of one delivery after one run. An error inside a check counts for its objective only."""
    def guarded(objective, check, *args):
        try:
            result = check(*args)
            if run == 2:
                finished.add((objective, delivery))
            return result
        except Exception as error:
            fail(objective, delivery, run, f"the check could not read your tables: {str(error).splitlines()[0][:200]}")

    spark.read.schema(VOID_SCHEMA).parquet(LANDING_VOIDS).select("event_id").createOrReplaceTempView("voids_landed")
    guarded(1, check_bronze, delivery, run)
    changed = change_started()
    silver = guarded(2, check_silver, delivery, run, changed)
    guarded(2, check_gold, delivery, run, silver, changed)
    if not silver:
        return
    if delivery == 2:
        guarded(3, check_events, 3, delivery, run, ["group_1"], silver, changed)
        guarded(3, check_sent_at, delivery, run)
    if delivery == 3:
        guarded(3, check_events, 3, delivery, run, ["group_2"], silver, changed)
        guarded(4, check_events, 4, delivery, run, ["group_3", "group_4", "group_5"], silver, changed)
        expected = EXPECTED["events"][3] - (EXPECTED_VOIDS["voided events"][3] if changed else 0)
        if silver["events_with_account"] != expected:
            fail(4, delivery, run, f"silver_usage has {silver['events_with_account']} events, expected {expected}.")
    # Whatever the checks above do not name still shows in the total
    have, want = number(silver["cents"]), (EXPECTED_VOIDS if changed else EXPECTED)["cents"][delivery]
    if have != want and not any(f[1] == delivery for f in failures):
        fail(delivery + 1, delivery, run, f"the total of silver_usage is {have} cents, expected {want}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The run that is stopped
# MAGIC In delivery 3 the check first stops your notebook after bronze, the way a crash would.

# COMMAND ----------

def run_solution():
    """Runs your notebook from the first cell to the last. Returns whether it finished."""
    try:
        dbutils.notebook.run("./01_Your_Solution", 900)
        return True
    except Exception:
        return False


def stop_file_there():
    folder, name = STOP_FILE.rsplit("/", 1)
    return any(f.name == name for f in dbutils.fs.ls(folder))


def silver_state():
    """A fingerprint of silver_usage. None for a view: it changes when bronze does."""
    kind = spark.sql(f"""
        SELECT table_type FROM {CATALOG_NAME}.information_schema.tables
        WHERE table_schema = 'billing' AND table_name = 'silver_usage'
    """).first()
    if not kind or "VIEW" in kind["table_type"]:
        return None
    return tuple(spark.sql(f"SELECT COUNT(*), BIT_XOR(XXHASH64(event_id, quantity, sent_at)) FROM {SILVER_TABLE}").first())


def stop_halfway():
    """Has your notebook stopped after bronze once. Returns two messages when something went wrong, else None."""
    print("Delivery 3: the next run is stopped halfway on purpose. The failed run below belongs to the check, not to you.")
    bronze_before, silver_before = spark.table(BRONZE_TABLE).count(), silver_state()
    dbutils.fs.put(STOP_FILE, "stop", True)
    ran_to_the_end = run_solution()
    still_there = stop_file_there()
    if still_there:
        dbutils.fs.rm(STOP_FILE)
    cell = "Failed: the stop cell in 01_Your_Solution"
    if still_there and not ran_to_the_end:
        return ("Your notebook stopped in delivery 3, above the stop cell. Open 01_Your_Solution and choose Run all: the failing cell shows the error.",
                "Failed: your notebook stopped with an error in delivery 3, before the stop cell")
    if still_there:
        return "The stop cell is missing. Copy it back from 98_Solution, between your load and silver.", cell
    if ran_to_the_end:
        return "The stop cell did not stop the job. Let it raise its error, with nothing around it.", cell
    if spark.table(BRONZE_TABLE).count() <= bronze_before:
        return "The stop cell ran before your load was done. It belongs below the load, and the load has to finish before it.", cell
    if silver_before and silver_state() != silver_before:
        return "The stop cell ran after silver was built. It belongs between your load and silver.", cell
    cents = number(spark.sql(f"SELECT SUM(amount_cents) AS cents FROM {GOLD_TABLE}").first()["cents"])
    totals = (EXPECTED_VOIDS if change_started() else EXPECTED)["cents"]
    note = " (still the one of delivery 2)" if cents == totals[2] else ""
    gold_lines.append(f"Gold total after delivery 3, stopped after bronze: {cents}{note}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The nights
# MAGIC Now the check plays the deliveries one after the other, and ends early when one does not hold.

# COMMAND ----------

stopped_runs = []    # runs that ended with an error of your own
stop_problem = None

start_over()
for delivery in range(1, last_delivery + 1):
    land(delivery)
    if delivery == 3:
        stop_problem = stop_halfway()
        if stop_problem:
            print(stop_problem[0])
            break
    for run in (1, 2):
        if not run_solution():
            stopped_runs.append(f"delivery {delivery}, run {run}")
            print(f"Your notebook stopped in delivery {delivery}, run {run}. Open 01_Your_Solution and choose Run all: the failing cell shows the error.")
        check_tables(delivery, run)
    if failures or stopped_runs:
        break

if failures or stopped_runs or stop_problem:
    print(f"Your tables stand as they were after delivery {delivery}. Look at them now.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The result
# MAGIC `not checked` means the check did not get that far. A `-` means the objective only starts with a later delivery.

# COMMAND ----------

def state(objective, delivery):
    if any(f[:2] == (objective, delivery) for f in failures):
        return "failed"
    if (objective, delivery) in finished:
        return "passed"
    return "-" if delivery < {3: 2, 4: 3}.get(objective, 1) else "not checked"


print(" " * 16 + "".join(f"delivery {d}".ljust(14) for d in (1, 2, 3)))
for objective in (1, 2, 3, 4):
    print(label(objective).ljust(16) + "".join(state(objective, d).ljust(14) for d in (1, 2, 3)))

if any(f[0] == CHANGE for f in failures):
    print("\nChange request: not right yet")
elif any(objective == CHANGE for objective, _ in finished):
    print("\nChange request: passed" + ("" if last_delivery == 3 else " so far"))
else:
    print("\nChange request: not started")

if stopped_runs:
    print(f"\nYour notebook stopped with an error in {stopped_runs[0]}. Fix that first: open 01_Your_Solution and choose Run all.")
for _, _, message in failures:
    print("\n" + message)

print()
for line in gold_lines:
    print(line)

if state(4, 3) == "passed":
    print("\n" + what_you_avoided())

# COMMAND ----------

if failures:
    names = sorted({f[0] for f in failures}, key=lambda name: (name == CHANGE, str(name)))
    raise Exception("Failed: " + ", ".join(label(name) for name in names))
if stop_problem:
    raise Exception(stop_problem[1])
if stopped_runs:
    raise Exception(f"Failed: your notebook stopped with an error in {stopped_runs[0]}")

if last_delivery < 3:
    print(f"Everything holds up to delivery {last_delivery}. The lab is done when it holds with deliveries = 3.")
else:
    print("Seven runs, one of them stopped halfway, and every total is right in the end. You can run last night's job again. The lab is done.")
    print("Now open 98_Solution, even if you never needed it: read Objectives 3 and 4 and \"Before you use this at work\".")
    if any(objective == CHANGE for objective, _ in finished):
        print("The change request holds too. What is left are the three questions at the end of 01_Your_Solution. Our answers are in 98_Solution.")
    else:
        print("After that, if you have another hour, go on with the change request and three questions at the end of 01_Your_Solution.")
