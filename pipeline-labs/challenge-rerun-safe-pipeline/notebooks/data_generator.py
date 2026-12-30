# Databricks notebook source
# MAGIC %md
# MAGIC # The data
# MAGIC **This notebook plants the problems. Open it when all four objectives pass.**
# MAGIC
# MAGIC It holds functions only. The other notebooks pull it in with `%run ./data_generator`, after `%run ./variables`.

# COMMAND ----------

from pyspark.sql import functions as F

# Every row is worked out from an event number n, so each run gives the same rows.
# A part is (first n, last n not included, version).
DELIVERIES = {
    1: {"day": "2026-03-02", "row_count": 180_000, "void_count": 0, "void_parts": [],
        "parts": [(0, 178_500, 1), (3_000, 4_500, 1)]},
    2: {"day": "2026-03-03", "row_count": 140_000, "void_count": 500,
        "void_parts": [(40_000, 40_200), (230_000, 230_100), (400_600, 400_800)],
        "parts": [(200_000, 320_000, 1), (10_000, 22_000, 2), (20_000, 28_000, 1)]},
    3: {"day": "2026-03-04", "row_count": 128_000, "void_count": 400,
        "void_parts": [(50_000, 50_250), (240_000, 240_150)],
        "parts": [(400_000, 520_000, 1), (520_000, 520_700, 1), (30_000, 31_500, 2), (10_000, 10_500, 3),
                  (210_000, 211_000, 2), (12_000, 14_500, 1), (220_000, 221_800, 1)]},
}

# Rules on n that give some rows another value in one column
PART_A = "(n < 2100 OR n >= 520000)"
PART_B = "(n BETWEEN 2100 AND 2999 OR n BETWEEN 200000 AND 200599 OR n BETWEEN 400000 AND 400599)"
PART_C = "(n BETWEEN 400600 AND 405599)"

# What the check asks for: the same kind of parts, with the version that counts
EVENT_GROUPS = {
    "group_1": [(10_000, 22_000, 2)],
    "group_2": [(10_500, 12_000, 2), (14_500, 22_000, 2)],
    "group_3": [(400_000, 520_000, 1)],
    "group_4": [(30_000, 31_500, 2), (10_000, 10_500, 3), (210_000, 211_000, 2)],
    "group_5": [(12_000, 14_500, 2)],
}

# For the numbers per account and day: the parts that count after each delivery, and the parts to take off again
DAY_PARTS = {
    1: ([(2_100, 178_500, 1)],
        [(0, 0, 1)]),
    2: ([(2_100, 10_000, 1), (10_000, 22_000, 2), (22_000, 178_500, 1), (200_000, 320_000, 1)],
        [(40_000, 40_200, 1), (230_000, 230_100, 1)]),
    3: ([(2_100, 10_000, 1), (10_000, 10_500, 3), (10_500, 22_000, 2), (22_000, 30_000, 1), (30_000, 31_500, 2),
         (31_500, 178_500, 1), (200_000, 210_000, 1), (210_000, 211_000, 2), (211_000, 320_000, 1), (400_000, 520_000, 1)],
        [(40_000, 40_200, 1), (50_000, 50_250, 1), (230_000, 230_100, 1), (240_000, 240_150, 1), (400_600, 400_800, 1)]),
}

# COMMAND ----------

EVENT_ID = "CONCAT('ev_', LOWER(LPAD(HEX(PMOD(n * 2654435761, 4294967296)), 8, '0')))"


def usage_rows(parts, day):
    """The rows of these parts, as they stand in a file that arrives on this day."""
    numbers = " UNION ALL ".join(f"SELECT n, {version} AS version FROM range({start}, {end}) AS t(n)"
                                 for start, end, version in parts)
    return spark.sql(f"""
        WITH numbers AS ({numbers}),
        dated AS (
            SELECT n, version,
                   PMOD(PMOD(n * 13 + 5, 9973), 3) AS k,
                   PMOD(n * 104729 + 31, 10007) AS q,
                   CASE WHEN n < 200000 THEN DATE'2026-02-27' + CAST(PMOD(PMOD(n * 17, 7919), 3) AS INT)
                        WHEN n < 400000 OR {PART_C} THEN DATE'2026-03-02'
                        ELSE DATE'2026-03-03' END AS usage_date
            FROM numbers
        )
        SELECT {EVENT_ID} AS event_id,
               CASE WHEN NOT {PART_A}
                    THEN CONCAT('acct_', LPAD(CAST(1 + PMOD(PMOD(n * 7919 + 17, 100003), 400) AS STRING), 4, '0'))
                    END AS account_id,
               CASE k WHEN 0 THEN 'api_calls' WHEN 1 THEN 'storage_gb' ELSE 'emails_sent' END AS meter,
               CASE WHEN {PART_B} THEN 'credit' ELSE 'usage' END AS entry_type,
               CAST(CASE WHEN {PART_B} THEN -(5 + PMOD(q, 20)) ELSE 20 + PMOD(q, 80) END
                    - CASE WHEN version >= 2 THEN (CASE WHEN n BETWEEN 15000 AND 17999 THEN -1 ELSE 1 END) * (1 + PMOD(PMOD(n * 37, 10007), 15)) ELSE 0 END
                    - CASE WHEN version >= 3 THEN 1 ELSE 0 END AS BIGINT) AS quantity,
               CAST(k + 1 AS BIGINT) AS unit_price_cents,
               usage_date,
               TIMESTAMP_SECONDS(
                   CASE WHEN version >= 2 THEN CAST(UNIX_DATE(DATE'{day}') AS BIGINT) * 86400 - 64800 + PMOD(n * 59, 57600)
                        WHEN {PART_C} THEN CAST(UNIX_DATE(DATE'2026-03-03') AS BIGINT) * 86400 + 43200 + PMOD(n * 53, 36000)
                        ELSE CAST(UNIX_DATE(usage_date) AS BIGINT) * 86400 + 300 + PMOD(n * 53, 86400) END) AS sent_at
        FROM dated
    """)


def void_rows(parts, day):
    """The rows of a void file that arrives on this day."""
    numbers = " UNION ALL ".join(f"SELECT n FROM range({start}, {end}) AS t(n)" for start, end in parts)
    return spark.sql(f"""
        SELECT {EVENT_ID} AS event_id,
               TIMESTAMP_SECONDS(CAST(UNIX_DATE(DATE'{day}') AS BIGINT) * 86400 - 57600 + PMOD(n * 61, 36000)) AS voided_at,
               CASE PMOD(n, 3) WHEN 0 THEN 'test traffic' WHEN 1 THEN 'wrong account' ELSE 'duplicate contract' END AS reason
        FROM ({numbers}) AS numbers
    """)


def event_group(*names):
    """The events of these groups, each with the quantity it should have."""
    parts = [part for name in names for part in EVENT_GROUPS[name]]
    return usage_rows(parts, "2026-03-04").select("event_id", "quantity")


def day_numbers(delivery):
    """The three numbers of each account and day after this delivery."""
    counted, taken_off = DAY_PARTS[delivery]
    usage_rows(counted, "2026-03-04").createOrReplaceTempView("rows_counted")
    usage_rows(taken_off, "2026-03-04").createOrReplaceTempView("rows_taken_off")
    return spark.sql("""
        SELECT account_id, usage_date, SUM(sign) AS events, SUM(sign * quantity * unit_price_cents) AS amount_cents,
               COUNT_IF(sign < 0) AS voided_events
        FROM (SELECT 1 AS sign, * FROM rows_counted UNION ALL SELECT -1 AS sign, * FROM rows_taken_off) AS signed_rows
        GROUP BY account_id, usage_date
    """)

# COMMAND ----------

def file_names(folder):
    """The Parquet files in a folder. A folder that is not there has none."""
    try:
        return sorted(f.name for f in dbutils.fs.ls(folder) if f.name.endswith(".parquet"))
    except Exception:
        return []


def empty_folder(folder):
    dbutils.fs.mkdirs(folder)
    dbutils.fs.rm(folder, True)
    dbutils.fs.mkdirs(folder)


def write_files(rows, folder, name, file_count):
    """Writes the rows as file_count Parquet files with names of their own."""
    writing = f"{OUTBOX}/writing"
    rows.repartition(file_count, "event_id").write.mode("overwrite").parquet(writing)
    written = file_names(writing)
    if len(written) != file_count:
        raise RuntimeError(f"Expected {file_count} files for {name}, got {len(written)}. Run the setup again.")
    for number, part in enumerate(written, 1):
        target = f"{name}_{number}.parquet" if file_count > 1 else f"{name}.parquet"
        dbutils.fs.mv(f"{writing}/{part}", f"{folder}/{target}")
    dbutils.fs.rm(writing, True)


def rows_per_day(folder, prefix):
    """{day of the delivery: rows} for a folder of delivery files."""
    if not file_names(folder):
        return {}
    day = F.substring(F.col("_metadata.file_name"), len(prefix) + 1, 10)
    return {r["day"]: r["count"] for r in spark.read.parquet(folder).select(day.alias("day")).groupBy("day").count().collect()}


def deliveries_ready():
    usage = {d["day"]: d["row_count"] for d in DELIVERIES.values()}
    voids = {d["day"]: d["void_count"] for d in DELIVERIES.values() if d["void_count"]}
    return (len(file_names(f"{OUTBOX}/usage")) == 4 * len(usage)
            and rows_per_day(f"{OUTBOX}/usage", "usage_") == usage
            and rows_per_day(f"{OUTBOX}/voids", "voids_") == voids)


def create_deliveries():
    """Writes the files of all three deliveries to OUTBOX, unless they are there already."""
    if deliveries_ready():
        return
    empty_folder(OUTBOX)
    dbutils.fs.mkdirs(f"{OUTBOX}/usage")
    dbutils.fs.mkdirs(f"{OUTBOX}/voids")
    for d in DELIVERIES.values():
        write_files(usage_rows(d["parts"], d["day"]), f"{OUTBOX}/usage", f"usage_{d['day']}", 4)
        if d["void_parts"]:
            write_files(void_rows(d["void_parts"], d["day"]), f"{OUTBOX}/voids", f"voids_{d['day']}", 1)
    if not deliveries_ready():
        raise RuntimeError("The files are not complete. Run 00_Setup_Environment again.")


def land(delivery):
    """Copies the files of a delivery that are not in the landing folders yet, and returns their names."""
    if not file_names(f"{OUTBOX}/usage"):
        raise RuntimeError("There are no files to land. Run 00_Setup_Environment first.")
    copied = []
    for source, target in ((f"{OUTBOX}/usage", LANDING_USAGE), (f"{OUTBOX}/voids", LANDING_VOIDS)):
        landed = file_names(target)
        for name in file_names(source):
            if DELIVERIES[delivery]["day"] in name and name not in landed:
                dbutils.fs.cp(f"{source}/{name}", f"{target}/{name}")
                copied.append(name)
    return copied


def start_over():
    """Empties the landing folders, the billing schema and everything a load remembers under STATE_PATH."""
    for folder in (LANDING_USAGE, LANDING_VOIDS, STATE_PATH, STOP_FILE.rsplit("/", 1)[0]):
        empty_folder(folder)
    spark.sql(f"DROP SCHEMA IF EXISTS {BILLING_SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {BILLING_SCHEMA}")


def what_you_avoided():
    return ("Delivery 3 brought back 2,500 events in an old version, a day after their correction. If the newest file "
            "had won, the invoices would be $399.32 too high, with every row count right.")
