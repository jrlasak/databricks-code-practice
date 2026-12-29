# Databricks notebook source
# MAGIC %md
# MAGIC # The data
# MAGIC `00_Setup_Crime_Scene` runs this notebook. Reading it ends the mystery.
# MAGIC
# MAGIC Every random draw is the md5 value of a fixed text, so the tables hold the same rows on every run.

# COMMAND ----------

HISTORY_START = 1767744000  # 2026-01-07 00:00 UTC, in seconds
HISTORY_END = "2026-03-05 09:00:00"
DAY_COUNT = 58
HOUR_COUNT = 1377

DAILY_AVERAGE = 1200
WEEKDAY_FACTORS = "1.00D, 0.97D, 0.96D, 0.98D, 1.02D, 1.16D, 1.21D"  # Monday to Sunday
HOUR_WEIGHTS = "8, 13, 16, 18, 20, 24, 34, 56, 94, 144, 202, 264, 328, 390, 450, 510, 572, 638, 710, 790, 874, 946, 992, 1012"
PRICES_PENCE = "1800, 2200, 2400, 2800, 3200, 3600, 3900, 4500, 5200, 6500"

WEB_RELEASE_TS = "2026-03-03 22:12:26"
APP_RELEASE_TS = "2026-03-03 22:38:12"
STOCK_RELEASE_TS = "2026-02-11 10:15:30"
STOCK_RETRY_DAY = "2026-03-03"

SKU_COUNT = 1200


def draw(key, tag):
    """SQL for one number from 0 up to 1, always the same for the same key and tag."""
    return f"(CAST(conv(substring(md5(concat_ws('|', 'tw4', {key}, '{tag}')), 1, 8), 16, 10) AS BIGINT) / 4294967296)"


def build(table, query):
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(f"CREATE TABLE {table} AS {query}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: eight weeks of orders

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW day_plan AS
SELECT id AS d,
       CAST(round({DAILY_AVERAGE} * element_at(array({WEEKDAY_FACTORS}), weekday(date_add(DATE'2026-01-07', CAST(id AS INT))) + 1)
                  * (0.98D + 0.04D * {draw("CAST(id AS STRING)", "day")})) AS INT) AS day_orders
FROM range({DAY_COUNT})
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW order_keys AS
SELECT d, concat_ws('|', CAST(d AS STRING), CAST(i AS STRING)) AS k
FROM day_plan LATERAL VIEW explode(sequence(0, day_orders - 1)) AS i
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW order_draws AS
SELECT k,
       timestamp_seconds({HISTORY_START} + d * 86400
                         + size(filter(array({HOUR_WEIGHTS}), w -> w <= {draw("k", "hour")} * 1012)) * 3600
                         + CAST(floor({draw("k", "sec")} * 3600) AS BIGINT)) AS order_ts,
       {draw("k", "channel")} AS channel_draw,
       {draw("k", "sample")} < 0.15D AS is_sample,
       {draw("k", "rolls")} AS rolls_draw,
       element_at(array({PRICES_PENCE}), CAST(floor({draw("k", "price")} * 10) AS INT) + 1) AS price_pence,
       concat('C', lpad(CAST(CAST(floor({draw("k", "cust")} * 28000) AS INT) + 1 AS STRING), 5, '0')) AS customer_id,
       {draw("k", "gift")} AS gift_draw
FROM order_keys
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW order_rows AS
SELECT k, order_ts, customer_id, price_pence, gift_draw,
       CASE WHEN channel_draw < 0.40D THEN 'app' WHEN channel_draw < 0.90D THEN 'web' ELSE 'phone' END AS channel,
       CASE WHEN is_sample THEN 0
            WHEN rolls_draw < 0.10D THEN 1 WHEN rolls_draw < 0.32D THEN 2 WHEN rolls_draw < 0.55D THEN 3
            WHEN rolls_draw < 0.74D THEN 4 WHEN rolls_draw < 0.86D THEN 5 WHEN rolls_draw < 0.94D THEN 6
            WHEN rolls_draw < 0.98D THEN 8 ELSE 10 END AS rolls
FROM order_draws
WHERE order_ts < TIMESTAMP'{HISTORY_END}'
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW normal_orders AS
SELECT concat('TF', CAST(100000 + row_number() OVER (ORDER BY order_ts, k) AS STRING)) AS order_id,
       order_ts, channel, customer_id, rolls,
       CASE WHEN rolls > 0 AND rolls * price_pence < 7500 THEN 495 ELSE 0 END AS shipping_pence,
       rolls * price_pence AS goods_pence,
       date_trunc('HOUR', order_ts) + INTERVAL 62 MINUTES AS ingested_at,
       gift_draw
FROM order_rows
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: the raw orders, and the tables made from them

# COMMAND ----------

build(ORDERS_RAW, f"""
WITH priced AS (
  SELECT *, CAST((goods_pence + shipping_pence) / 100 AS DECIMAL(10,2)) AS order_value,
         channel = 'app' AND order_ts >= TIMESTAMP'{APP_RELEASE_TS}' AS after_app_release
  FROM normal_orders
)
SELECT order_id, order_ts, channel, customer_id, rolls,
       CAST(shipping_pence / 100 AS DECIMAL(10,2)) AS shipping_amount,
       CASE WHEN NOT after_app_release THEN order_value END AS order_total,
       ingested_at,
       CASE WHEN channel = 'web' AND order_ts >= TIMESTAMP'{WEB_RELEASE_TS}' AND gift_draw < 0.04D THEN 'Gift wrap' END AS gift_note,
       CASE WHEN after_app_release THEN order_value END AS total_amount
FROM priced
ORDER BY order_id
""")

build(ORDERS, f"""
SELECT order_id, order_ts, channel, customer_id, order_total
FROM {ORDERS_RAW}
WHERE order_total > 0
ORDER BY order_id
""")

build(DAILY_REVENUE, f"""
SELECT date(order_ts) AS order_date,
       CAST(sum(order_total) AS DECIMAL(12,2)) AS revenue,
       count(*) AS orders,
       CAST(avg(order_total) AS DECIMAL(10,2)) AS avg_order_value
FROM {ORDERS}
GROUP BY date(order_ts)
ORDER BY order_date
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: stock levels, job runs and table history

# COMMAND ----------

build(STOCK_LEVELS, f"""
SELECT sku, warehouse,
       CAST(floor({draw("concat_ws('|', sku, warehouse)", "units")} * 400) AS INT) AS units_on_hand,
       concat(substring('ABCDEFGH', CAST(floor({draw("concat_ws('|', sku, warehouse)", "aisle")} * 8) AS INT) + 1, 1), '-',
              lpad(CAST(CAST(floor({draw("concat_ws('|', sku, warehouse)", "bin")} * 60) AS INT) + 1 AS STRING), 2, '0')) AS bin_location,
       TIMESTAMP'2026-03-04 22:52:00' AS synced_at
FROM (SELECT concat('WP', lpad(CAST(id + 1 AS STRING), 4, '0')) AS sku FROM range({SKU_COUNT}))
CROSS JOIN (SELECT explode(array('Leeds', 'Bristol')) AS warehouse)
ORDER BY sku, warehouse
""")

# One row per hourly run: the rows of the hour before, and the running totals at that time.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW hourly_loads AS
WITH hours AS (
  SELECT timestamp_seconds({HISTORY_START} + (id + 1) * 3600) AS run_hour FROM range({HOUR_COUNT})
),
raw_rows AS (
  SELECT ingested_at - INTERVAL 2 MINUTES AS run_hour, count(*) AS n FROM {ORDERS_RAW} GROUP BY 1
),
paid_rows AS (
  SELECT date_trunc('HOUR', order_ts) + INTERVAL 1 HOUR AS run_hour, count(*) AS n FROM {ORDERS} GROUP BY 1
),
new_days AS (
  SELECT run_hour, count(*) AS n
  FROM (SELECT date_trunc('HOUR', min(order_ts)) + INTERVAL 1 HOUR AS run_hour FROM {ORDERS} GROUP BY date(order_ts))
  GROUP BY 1
)
SELECT h.run_hour,
       coalesce(r.n, 0) AS rows_in,
       coalesce(p.n, 0) AS rows_out,
       sum(coalesce(p.n, 0)) OVER (ORDER BY h.run_hour) AS orders_so_far,
       sum(coalesce(n.n, 0)) OVER (ORDER BY h.run_hour) AS days_so_far
FROM hours h
LEFT JOIN raw_rows r ON r.run_hour = h.run_hour
LEFT JOIN paid_rows p ON p.run_hour = h.run_hour
LEFT JOIN new_days n ON n.run_hour = h.run_hour
""")

# The nightly stock job, with one retry.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW stock_runs AS
WITH nights AS (
  SELECT timestamp_seconds({HISTORY_START} + id * 86400 + 81900) AS started_at FROM range({DAY_COUNT} - 1)
)
SELECT started_at, started_at + INTERVAL 7 MINUTES AS ended_at,
       date(started_at) <> DATE'{STOCK_RETRY_DAY}' AS ok
FROM nights
UNION ALL
SELECT TIMESTAMP'{STOCK_RETRY_DAY} 23:20:00', TIMESTAMP'{STOCK_RETRY_DAY} 23:27:00', true
""")

build(PIPELINE_RUNS, """
WITH runs AS (
  SELECT 'ingest_orders' AS job_name, 'checkout' AS source, 'bronze.orders_raw' AS target,
         run_hour + INTERVAL 1 MINUTE AS started_at, run_hour + INTERVAL 2 MINUTES AS ended_at,
         'SUCCEEDED' AS status, CAST(rows_in AS BIGINT) AS rows_processed, CAST(NULL AS STRING) AS error_message
  FROM hourly_loads
  UNION ALL
  SELECT 'load_orders', 'bronze.orders_raw', 'silver.orders',
         run_hour + INTERVAL 4 MINUTES, run_hour + INTERVAL 5 MINUTES, 'SUCCEEDED', rows_in, NULL
  FROM hourly_loads
  UNION ALL
  SELECT 'build_daily_revenue', 'silver.orders', 'gold.daily_revenue',
         run_hour + INTERVAL 7 MINUTES, run_hour + INTERVAL 8 MINUTES, 'SUCCEEDED', orders_so_far, NULL
  FROM hourly_loads
  UNION ALL
  SELECT 'sync_stock', 'warehouse', 'silver.stock_levels', started_at, ended_at,
         CASE WHEN ok THEN 'SUCCEEDED' ELSE 'FAILED' END,
         CASE WHEN ok THEN 2400 ELSE 0 END,
         CASE WHEN NOT ok THEN 'Timed out writing to silver.stock_levels: storage did not answer within 420 seconds' END
  FROM stock_runs
)
SELECT concat('R', lpad(CAST(row_number() OVER (ORDER BY started_at) AS STRING), 6, '0')) AS run_id, *
FROM runs
ORDER BY run_id
""")

# COMMAND ----------


def new_column(name, data_type):
    """SQL for the parameters Delta saves when a column is added."""
    return ("map('columns', '[{\"column\":{\"name\":\"" + name + "\",\"type\":\"" + data_type
            + "\",\"nullable\":true,\"metadata\":{}}}]')")


NO_VALUES = "CAST(map() AS MAP<STRING, STRING>)"

build(TABLE_HISTORY, f"""
WITH changes AS (
  SELECT explode(array('bronze.orders_raw', 'silver.orders', 'gold.daily_revenue', 'silver.stock_levels')) AS table_name,
         TIMESTAMP'2026-01-06 09:00:00' AS `timestamp`, 'svc-platform' AS userName, 'CREATE TABLE' AS operation,
         {NO_VALUES} AS operationParameters, {NO_VALUES} AS operationMetrics
  UNION ALL
  SELECT 'bronze.orders_raw', run_hour + INTERVAL 2 MINUTES, 'svc-orders', 'WRITE',
         map('mode', 'Append'), map('numOutputRows', CAST(rows_in AS STRING))
  FROM hourly_loads
  UNION ALL
  SELECT 'silver.orders', run_hour + INTERVAL 5 MINUTES, 'svc-orders', 'MERGE',
         map('predicate', '["(t.order_id = s.order_id)"]',
             'matchedPredicates', '[]',
             'notMatchedPredicates', '[{{"predicate":"(s.order_total > 0)","actionType":"insert"}}]'),
         map('numSourceRows', CAST(rows_in AS STRING), 'numTargetRowsInserted', CAST(rows_out AS STRING),
             'numTargetRowsUpdated', '0', 'numTargetRowsDeleted', '0')
  FROM hourly_loads
  UNION ALL
  SELECT 'gold.daily_revenue', run_hour + INTERVAL 8 MINUTES, 'svc-orders', 'WRITE',
         map('mode', 'Overwrite'), map('numOutputRows', CAST(days_so_far AS STRING))
  FROM hourly_loads
  UNION ALL
  SELECT 'silver.stock_levels', ended_at, 'svc-stock', 'WRITE', map('mode', 'Overwrite'), map('numOutputRows', '2400')
  FROM stock_runs WHERE ok
  UNION ALL
  SELECT 'bronze.orders_raw', timestamp_seconds({HISTORY_START} + id * 86400 + 12600), 'svc-platform', 'OPTIMIZE',
         {NO_VALUES}, {NO_VALUES}
  FROM range({DAY_COUNT})
  UNION ALL
  SELECT 'silver.orders', timestamp_seconds({HISTORY_START} + id * 86400 + 13200), 'svc-platform', 'OPTIMIZE',
         {NO_VALUES}, {NO_VALUES}
  FROM range({DAY_COUNT})
  UNION ALL
  SELECT 'bronze.orders_raw', TIMESTAMP'{WEB_RELEASE_TS}', 'svc-web-release', 'ADD COLUMNS',
         {new_column("gift_note", "string")}, {NO_VALUES}
  UNION ALL
  SELECT 'silver.stock_levels', TIMESTAMP'{STOCK_RELEASE_TS}', 'svc-platform', 'ADD COLUMNS',
         {new_column("bin_location", "string")}, {NO_VALUES}
  UNION ALL
  SELECT 'bronze.orders_raw', TIMESTAMP'{APP_RELEASE_TS}', 'svc-app-release', 'ADD COLUMNS',
         {new_column("total_amount", "decimal(10,2)")}, {NO_VALUES}
)
SELECT table_name,
       CAST(row_number() OVER (PARTITION BY table_name ORDER BY `timestamp`) - 1 AS BIGINT) AS version,
       `timestamp`, userName, operation, operationParameters, operationMetrics
FROM changes
ORDER BY `timestamp`, table_name
""")
