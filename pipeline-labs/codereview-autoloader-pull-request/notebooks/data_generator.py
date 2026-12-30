# Databricks notebook source
# MAGIC %md
# MAGIC # The data
# MAGIC **Open this after your review.** It shows what is in the files.
# MAGIC
# MAGIC It holds functions only. `00_Setup_Environment` pulls it in with `%run ./data_generator`, after `%run ./variables`.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# Every event is worked out from its number n, so each run gives the same files.
# Nights count from 0 (2026-03-02) to 6 (2026-03-08).
NUM_EVENTS = 193_000

# Rules that give some events another value
PART_A = "platform = 'app' AND customer_id < 1000 AND night >= 3"
PART_B = "platform = 'web' AND event_type IN ('view', 'click') AND night >= 3 AND customer_id >= 1000 AND k_url < 30"
PART_C = "platform = 'app' AND k_misc < 30"
PART_D = "platform = 'app' AND k_misc >= 970 AND night < 6"
PART_E = "event_type = 'purchase' AND k_misc % 40 <> 0"

EVENTS_SQL = f"""
    WITH draws AS (
        SELECT id AS n,
               PMOD(id * 2654435761, 4294967296) AS id_mix,
               PMOD(PMOD(id * 7919 + 17, 100003), 100) AS k_type,
               PMOD(PMOD(id * 104729 + 31, 99991), 100) AS k_plat,
               PMOD(id * 15485863 + 7, 99989) AS k_cust,
               PMOD(id * 6700417 + 11, 99971) AS k_amt,
               PMOD(PMOD(id * 32452843 + 5, 99961), 1000) AS k_misc,
               PMOD(PMOD(id * 49979687 + 3, 99929), 1000) AS k_url
        FROM range({NUM_EVENTS})
    ), base AS (
        SELECT *,
               CAST(PMOD(id_mix, 7) AS INT) AS night,
               CASE WHEN k_type < 62 THEN 'view' WHEN k_type < 89 THEN 'click' WHEN k_type < 92 THEN 'signup' ELSE 'purchase' END AS event_type,
               CASE WHEN k_plat < 60 THEN 'app' ELSE 'web' END AS platform,
               CASE WHEN k_cust % 50 = 0 THEN 1 + (k_cust DIV 50) % 600 ELSE 1000 + k_cust % 24000 END AS customer_id
        FROM draws
    ), events AS (
        SELECT *,
               CASE WHEN platform = 'app' THEN CASE WHEN {PART_A} THEN '5.0.0' ELSE '4.9.0' END END AS app_version,
               CASE WHEN {PART_E} THEN CAST((500 + k_amt % 11500) / 100 AS DECIMAL(10,2)) END AS amount,
               CONCAT('ev_', LOWER(LPAD(HEX(id_mix), 8, '0'))) AS event_id,
               CONCAT('user', customer_id, '@example.com') AS email,
               TIMESTAMP_SECONDS(CAST(UNIX_DATE(DATE'2026-03-02') + night AS BIGINT) * 86400 + PMOD(n * 53, 86400)) AS event_ts,
               CONCAT('https://kettlemoss.example/',
                      CASE event_type WHEN 'purchase' THEN 'checkout' WHEN 'signup' THEN 'welcome' ELSE CONCAT('p/', 100 + n % 400) END,
                      CASE WHEN {PART_B} THEN CONCAT('?utm_source=newsletter&email=user', customer_id, '@example.com') ELSE '' END) AS page_url,
               CASE WHEN {PART_C} THEN 1 WHEN {PART_D} THEN 2 ELSE 0 END AS sent_again
        FROM base
    )
    SELECT *, night AS file_night FROM events
    UNION ALL
    SELECT *, CASE sent_again WHEN 1 THEN night ELSE night + 1 END AS file_night FROM events WHERE sent_again > 0
"""


def event_lines():
    """One row per line of the files: file_name, event_ts and value, the event as JSON."""
    def as_json(amount):
        return f"""to_json(named_struct(
            'event_id', event_id, 'event_type', event_type, 'customer_id', customer_id, 'email', email,
            'platform', platform, 'app_version', app_version, 'page_url', page_url, 'amount', {amount},
            'event_ts', date_format(event_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'")))"""

    return spark.sql(EVENTS_SQL).select(
        F.expr("concat('events_', platform, '_', date_add(DATE'2026-03-02', file_night), '.json')").alias("file_name"),
        "event_ts",
        F.expr(f"""CASE WHEN app_version = '5.0.0' AND amount IS NOT NULL
                        THEN {as_json("named_struct('value', amount, 'currency', 'USD')")}
                        ELSE {as_json("amount")} END""").alias("value"))

# COMMAND ----------

def empty_volume(path):
    for entry in dbutils.fs.ls(path):
        dbutils.fs.rm(entry.path, True)


def write_files():
    """Writes one file per platform and night into the landing folder, each under its own name."""
    (event_lines()
        .repartition(14, "file_name")
        .sortWithinPartitions("file_name", "event_ts")
        .select("file_name", "value")
        .write.mode("overwrite")
        .partitionBy("file_name")
        .text(WORK_PATH))

    for folder in dbutils.fs.ls(WORK_PATH):
        name = folder.name.rstrip("/")
        if not name.startswith("file_name="):
            continue
        parts = [f.path for f in dbutils.fs.ls(folder.path) if f.name.startswith("part-")]
        if len(parts) != 1:
            raise RuntimeError(f"{name} was written in {len(parts)} pieces instead of one. Run 00_Setup_Environment again.")
        dbutils.fs.mv(parts[0], f"{LANDING_PATH}/{name.split('=', 1)[1]}")

    dbutils.fs.rm(WORK_PATH, True)
