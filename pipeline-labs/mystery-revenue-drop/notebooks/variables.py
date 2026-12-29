# Databricks notebook source
# MAGIC %md
# MAGIC # Names and helpers
# MAGIC The other notebooks run this one first. It holds the table names, sets the catalog and the time zone, and defines these helpers:
# MAGIC
# MAGIC - `show_sql(query)` runs a query and shows the result.
# MAGIC - `check(checkpoint)` compares the answers you wrote down with the right ones.
# MAGIC - `hint(checkpoint, number)` prints one hint.
# MAGIC - `check_repair()` looks at the table you build in `02_Incident_Report`.
# MAGIC - `print_report()` prints the report you write there.
# MAGIC
# MAGIC The answers and hints are stored encoded, so reading this notebook gives nothing away.

# COMMAND ----------

CATALOG = "tansyfold_walls"

ORDERS_RAW = f"{CATALOG}.bronze.orders_raw"
ORDERS = f"{CATALOG}.silver.orders"
DAILY_REVENUE = f"{CATALOG}.gold.daily_revenue"
STOCK_LEVELS = f"{CATALOG}.silver.stock_levels"
PIPELINE_RUNS = f"{CATALOG}.ops.pipeline_runs"
TABLE_HISTORY = f"{CATALOG}.ops.table_history"

REPAIR_ORDERS = f"{CATALOG}.repair.orders"

# COMMAND ----------

spark.sql("SET TIME ZONE 'UTC'")

if spark.sql(f"SHOW CATALOGS LIKE '{CATALOG}'").count() == 1:
    spark.sql(f"USE CATALOG {CATALOG}")
else:
    print(f"The catalog {CATALOG} does not exist yet. The notebook 00_Setup_Crime_Scene creates it.")

# COMMAND ----------

RIGHT = {
    "usual_revenue": "446cf099fee37e925428a1c54fb415c53840021634e3a25046b01dc040589132",
    "orders_that_day": "a5c49d6356649c31eeca0948203013b32b5db990b1b37ee84e3201b85f1c03b0",
    "week_before": "241af7e4db591b3748a25d37394ba77417153660085ac347d6e4007d264e0ad1",
    "still_found": "a18fbb164bb55c447830b3103ce77949f6bb78b5d601f26ad751a3e38b52ae0d",
    "first_missing_at": "5c56e187506d4d85709f0cef958b1b3df1b74bb1f13bff329a8872e4ecef3f7c",
    "changed_at": "6d41d49802b66215af5c5e38e2ea59facc2960341dbd7889f233f1d30aeeff2a",
    "rows_read": "af4cc008e2c0c785ca57298a4186dc4bcb2fb308a8f6b96e76182f8361606082",
    "rows_inserted": "96dd0e01380550205883a226b5eca35a5339fadaa88f583a9ef5953f75464492",
    "lost_after_recovery": "c93ca72e16daf2e17a9a0a9def82be5e907ef9b8e55034fe7eee75a6e8927e27",
    "placed_by_group": "6fc673d829ec57cf7bf46f9e107badace7120cb5795f7c196bf9bb09854196ee",
    "others_good_day": "928aaf4d537031e6d44d914b9d2e9f3bc060f7e3430f9a387d2cd8041962985e",
    "repair_rows": "4a2051d434a93825f356684ea146e8dbe61c804ccd83ad4037846b8438953ab9",
    "repair_wednesday": "70b265f64be739703c071df7b2c10d86b20ed00f3858bd5a1c94293d72d5e834",
}

AFTER = {
    "1": "V2VkbmVzZGF5IGhhcyA1OTggb3JkZXJzIHdoZXJlIGFib3V0IDk4MiBhcmUgdXN1YWwsIGFuZCBlYWNoIGlzIHdvcnRoIGFib3V0IGFzIG11Y2ggYXMgYWx3YXlzLiBPcmRlcnMgYXJlIG1pc3NpbmcsIG5vdCBjaGVhcGVyLiBPcGVuOiB3aGljaCBvbmVzPw==",
    "2": "VGhlIGFwcCdzIG9yZGVycyBhcmUgdGhlIG1pc3Npbmcgb25lcy4gQWxsIDQzNyBmcm9tIFdlZG5lc2RheSBhcmUgaW4gdGhlIHJhdyB0YWJsZSwgYW5kIG5vbmUgb2YgdGhlbSBpcyBpbiBzaWx2ZXIub3JkZXJzLiBUaGUgZnJlZSBzYW1wbGVzIG5ldmVyIGJlbG9uZyB0aGVyZSwgYnV0IHRoZSBwYWlkIG9uZXMgZG8uIE9wZW46IHdoYXQgbWFrZXMgdGhlIGFwcCdzIG9yZGVycyBkaWZmZXJlbnQ/",
    "3a": "U2l4IG1pbnV0ZXMgYmVmb3JlIHRoZSBmaXJzdCBsb3NzLCB0aGUgcmF3IHRhYmxlIGdvdCBhIG5ldyBjb2x1bW4sIGFuZCB0aGUgYXBwJ3MgdG90YWxzIGhhdmUgYmVlbiBpbiBpdCBldmVyIHNpbmNlLiBUaGUgd2ViIHNob3AncyBuZXcgY29sdW1uIGhhbGYgYW4gaG91ciBlYXJsaWVyIGRpZCBubyBoYXJtOiBpdHMgb3JkZXJzIGtlcHQgYXJyaXZpbmcuIE9wZW46IHdoeSBkaWQgdGhlIGxvYWQgdGhhdCBsb3N0IHRoZSBhcHAncyBvcmRlcnMgbm90IGZhaWw/",
    "3b": "VGhlIGxvYWQgcmVhZCA1MSBvcmRlcnMsIGluc2VydGVkIDM2IGFuZCBjYWxsZWQgdGhhdCBhIHN1Y2Nlc3MuIEl0cyBydWxlIGluc2VydHMgYW4gb3JkZXIgb25seSB3aGVuIG9yZGVyX3RvdGFsIGlzIGFib3ZlIDAsIGFuZCBhbiBlbXB0eSB0b3RhbCBuZXZlciBpcy4gVGhlIGZhaWxlZCBqb2Igd3JpdGVzIGEgdGFibGUgdGhhdCBubyBqb2Igb24gdGhlIHdheSB0byByZXZlbnVlIHJlYWRzLCBhbmQgNDE3IG1vcmUgb3JkZXJzIHdlcmUgbG9zdCBhZnRlciBpdCB3b3JrZWQgYWdhaW4uIE9wZW46IGRvZXMgeW91ciBjYXVzZSBleHBsYWluIGFsbCBvZiBpdD8=",
    "4": "Q2F1c2UgcHJvdmVuLiBZb3VyIGNhdXNlIGFjY291bnRzIGZvciBhbGwgMzgyIHBhaWQgb3JkZXJzIG1pc3Npbmcgb24gV2VkbmVzZGF5LCBhbmQgbm9ib2R5IGVsc2UgbG9zdCBvbmUuIEFib3V0IMKjMywzNDQgb2YgdGhlIGdhcCBpcyBsZWZ0OiA5ODAgb3JkZXJzIHdoZXJlIGFib3V0IDk4MiBhcmUgdXN1YWwsIGVhY2ggd29ydGggYWJvdXQgwqMzIGxlc3MuIFRoYXQgaXMgbm90IHBhcnQgb2YgdGhlIGluY2lkZW50LiBUaGUgbG9hZCBnb2VzIG9uIGxvc2luZyBhcHAgb3JkZXJzIGV2ZXJ5IGhvdXI6IGF0IHdvcmsgeW91IHN0b3AgdGhhdCBub3csIGJlZm9yZSBhbnkgYnJlYWsuIEhlcmUgdGhlIHRhYmxlcyBzdGF5IGFzIHRoZXkgYXJlLCBzbyB0aGlzIGlzIGEgZ29vZCBwbGFjZSB0byBzdG9wLiBUaGUgcmVwYWlyIGFuZCB0aGUgcmVwb3J0IGFyZSBpbiBgMDJfSW5jaWRlbnRfUmVwb3J0YCwgYWJvdXQgNTAgbWludXRlcy4=",
    "repair": "QWxsIHRocmVlIG51bWJlcnMgYXJlIHJpZ2h0LiBFdmVyeSBwYWlkIG9yZGVyIGlzIGluIHJlcGFpci5vcmRlcnMgb25jZSwgYW5kIHRoZSBmcmVlIHNhbXBsZXMgc3RheWVkIG91dC4=",
}

HINTS = {
    "1": [
        "SXMgZXZlcnkgcm93IG9uIHRoZSBkYXNoYm9hcmQgYSB3aG9sZSBkYXk/",
        "VGhlIHRvcCByb3cgc3RvcHMgYXQgMDk6MDAsIHNvIGl0IGlzIG5vdCBhIGZ1bGwgZGF5LiBUYWtlIHRoZSBmaXJzdCBsb3cgZGF5IHVuZGVyIGl0LiBBdmVyYWdlIHRoZSBzYW1lIHdlZWtkYXkgaW4gdGhlIGZvdXIgd2Vla3MgYmVmb3JlIGl0Lg==",
    ],
    "2": [
        "U29tZSBvcmRlcnMgd2VyZSBuZXZlciBtZWFudCB0byBhcnJpdmUuIEhvdyBtYW55IGFyZSBtaXNzaW5nIG9uIGEgZGF5IHdoZW4gYWxsIHdhcyB3ZWxsPw==",
        "VGFrZSBvbmUgZ29vZCBkYXkgYW5kIG9uZSBiYWQgZGF5LCBhbmQgc3BsaXQgYm90aCBpbiB0aGUgc2FtZSB3YXkuIE9ubHkgb25lIGdyb3VwIGNoYW5nZXMu",
    ],
    "3a": [
        "UHV0IGEgbG9zdCBvcmRlciBuZXh0IHRvIG9uZSB0aGF0IGFycml2ZWQgYW4gaG91ciBlYXJsaWVyLiBDb21wYXJlIHRoZW0gY29sdW1uIGJ5IGNvbHVtbi4=",
        "VGhlIGhpc3Rvcnkgc2hvd3Mgd2hvIGNoYW5nZWQgd2hhdC4gTW9yZSB0aGFuIG9uZSB0aGluZyBjaGFuZ2VkIGJlZm9yZSB0aGUgZmlyc3QgbG9zdCBvcmRlci4gRm9yIGVhY2ggY2hhbmdlLCBsb29rIGF0IHdoaWNoIG9yZGVycyBzdGlsbCBhcnJpdmVkIGFmdGVyIGl0Lg==",
    ],
    "3b": [
        "QSBqb2IgcmVwb3J0cyBob3cgbWFueSByb3dzIGl0IHByb2Nlc3NlZC4gSXMgdGhhdCB3aGF0IGl0IHJlYWQsIG9yIHdoYXQgaXQgd3JvdGU/",
        "VGhlIGhpc3Rvcnkgc2F5cyB3aGF0IGVhY2ggbG9hZCB3YXMgdG9sZCB0byBpbnNlcnQuIFRha2UgdGhlIGZpcnN0IGxvc3Qgb3JkZXIgYW5kIHJlYWQgdGhhdCBydWxlIHdpdGggaXRzIHZhbHVlcy4=",
    ],
    "4": [
        "QSBmcmVlIHNhbXBsZSB3YXMgbmV2ZXIgbWVhbnQgdG8gYXJyaXZlLiBIb3cgZG8geW91IHRlbGwgYSBwYWlkIG9yZGVyIHdoZW4gaXRzIHRvdGFsIGhhcyBtb3ZlZD8=",
        "VGFrZSB0aGUgdG90YWwgZnJvbSB3aGljaGV2ZXIgcGxhY2UgaGFzIGl0LCBvbiBib3RoIGRheXMgYW5kIGZvciBib3RoIGdyb3Vwcy4gVGhlbiBjb3VudCB3aGF0IHdhcyBwbGFjZWQgYW5kIHdoYXQgYXJyaXZlZC4=",
    ],
    "repair": [
        "TG9vayBhdCBvbmUgb2YgdGhlIHJvd3MgeW91IGp1c3QgYWRkZWQu",
        "VGhlIHJ1bGUgYW5kIHRoZSB2YWx1ZSB5b3UgaW5zZXJ0IGJvdGggcmVhZCB0aGUgdG90YWwuIFdvcmsgdGhlIHRvdGFsIG91dCBvbmNlLCBiZWZvcmUgdGhlIG1lcmdlLCBzbyBib3RoIHVzZSB0aGUgc2FtZSBvbmUu",
    ],
}

QUESTIONS = {
    "1": ["usual_revenue", "orders_that_day"],
    "2": ["week_before", "still_found"],
    "3a": ["first_missing_at", "changed_at"],
    "3b": ["rows_read", "rows_inserted", "lost_after_recovery"],
    "4": ["placed_by_group", "others_good_day"],
}

# Lines you write in your own words. The check only sees whether they are filled in.
OWN_WORDS = {"3b": ["why_left_out"], "4": ["not_explained"]}

# COMMAND ----------

import base64
import hashlib
import re
from decimal import Decimal, ROUND_HALF_UP


def _decode(text):
    return base64.b64decode(text).decode("utf-8")


def _is_right(name, text):
    return hashlib.sha256(f"{name}|{text}".encode()).hexdigest() == RIGHT[name]


def _as_text(answer):
    """One form for every way to write an answer: times to the minute, numbers to the whole."""
    text = str(answer).strip()
    if re.match(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}", text):
        return text[:16].replace("T", " ")
    text = re.sub(r"[\s£%,]", "", text).lstrip("-")
    if re.fullmatch(r"\d+\.\d+", text):
        text = str(Decimal(text).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    return text


def show_sql(query):
    """Runs one SQL query and shows the result."""
    lines = [line for line in query.splitlines() if line.strip() and not line.strip().startswith("--")]
    if not lines:
        print("No query yet.")
    elif "____" in query:
        print("Fill in the blank first.")
    else:
        display(spark.sql(query))


def _is_empty(name):
    answer = globals().get(name)
    return answer is None or not str(answer).strip()


def check(checkpoint):
    """Compares your answers for one checkpoint with the right ones."""
    right = 0
    for name in QUESTIONS[checkpoint]:
        answer = globals().get(name)
        if _is_empty(name):
            print(f"{name}: No answer yet.")
        elif _is_right(name, _as_text(answer)):
            print(f"{name}: Right.")
            right += 1
        else:
            print(f"{name}: Not right yet. You wrote {answer}.")
    still_empty = [name for name in OWN_WORDS.get(checkpoint, []) if _is_empty(name)]
    for name in still_empty:
        print(f"{name}: Still empty. Write your line, run that cell, then run the check again.")
    if right == len(QUESTIONS[checkpoint]) and not still_empty:
        print()
        print(_decode(AFTER[checkpoint]))


def hint(checkpoint, number):
    """Prints the first or the second hint for a checkpoint."""
    print(_decode(HINTS[checkpoint][number - 1]))


def check_repair():
    """Checks repair.orders: its rows, its totals and the revenue of Wednesday 4 March."""
    if not spark.catalog.tableExists(REPAIR_ORDERS):
        print("Not built yet: there is no table repair.orders.")
        return
    wanted = spark.table(ORDERS).columns
    absent = [c for c in wanted if c not in spark.table(REPAIR_ORDERS).columns]
    if absent:
        print(f"Not right yet: repair.orders has no column {', '.join(absent)}. It needs the columns of silver.orders.")
        return
    found = spark.sql(f"""
        SELECT count(*) AS all_rows,
               count_if(order_total IS NULL OR order_total = 0) AS rows_without_total,
               coalesce(sum(CASE WHEN date(order_ts) = '2026-03-04' THEN order_total END), 0) AS wednesday
        FROM {REPAIR_ORDERS}
    """).first()
    results = [
        (f"Rows in repair.orders: {found.all_rows:,}", _is_right("repair_rows", str(found.all_rows))),
        (f"Rows without a total, or with 0: {found.rows_without_total:,}", found.rows_without_total == 0),
        (f"Revenue on Wednesday 4 March: £{found.wednesday:,.2f}", _is_right("repair_wednesday", f"{found.wednesday:.2f}")),
    ]
    for text, is_right in results:
        print(f"{text}. {'Right.' if is_right else 'Not right yet.'}")
    if all(is_right for _, is_right in results):
        print()
        print(_decode(AFTER["repair"]))


REPORT_FIELDS = ["timeline", "impact", "cause", "evidence", "fix", "prevention", "ruled_out"]


def print_report():
    """Prints the seven fields of your report as one text."""
    for field in REPORT_FIELDS:
        text = str(globals().get(field) or "").strip()
        print(field.replace("_", " ").upper())
        print(text or "(empty)")
        print()
