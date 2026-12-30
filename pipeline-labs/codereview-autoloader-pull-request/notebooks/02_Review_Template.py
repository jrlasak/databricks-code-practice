# Databricks notebook source
# MAGIC %md
# MAGIC # Your review
# MAGIC Ilse's pull request is open, and you are the only reviewer. You have run both notebooks and read them. Now you check whether her claims hold, and then you write the review.
# MAGIC
# MAGIC **Time:** about 95 minutes: 65 for parts 1 to 3, and 30 for the review in part 4. After part 3 is a good place to stop for the day. To write into a text cell, double-click it.
# MAGIC
# MAGIC ## 1. Before you query
# MAGIC Would you approve the pull request now? Write yes or no. Then write up to three things you suspect, one line each. At the end you'll see how much you spotted on your own.
# MAGIC
# MAGIC **Your answer:**
# MAGIC
# MAGIC **What I suspect:**

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What the pull request says
# MAGIC Ilse believes every sentence in the table below. For each one:
# MAGIC
# MAGIC 1. Write down what her test showed about it.
# MAGIC 2. Where it showed nothing, run a query in the cells below.
# MAGIC 3. Decide whether the sentence holds from tomorrow on, when the job runs every night.
# MAGIC
# MAGIC The first row is done.
# MAGIC
# MAGIC | The pull request says | Her test showed | You found (number, first day in the data) | Holds? |
# MAGIC |---|---|---|---|
# MAGIC | Staff orders are left out | nothing directly | `SELECT COUNT(*) FROM kettlemoss_shop.silver.events WHERE customer_id < 1000` gives 0. Bronze has 3,986 such rows, repeats included | yes |
# MAGIC | What does not fit the schema is kept in `_rescued_data` | | | |
# MAGIC | A purchase without an amount was never paid and is left out | | | |
# MAGIC | The email address stays in bronze | | | |
# MAGIC | The app sends an event again when it gets no answer. These repeats are removed | | | |
# MAGIC | Marketing and the analysts can work with everything after bronze | | | |
# MAGIC | A job runs both notebooks every night at 02:00 | | | |
# MAGIC
# MAGIC If a sentence is true and still does harm, write down the harm.

# COMMAND ----------

# MAGIC %md
# MAGIC ### The tables and dates you need
# MAGIC Test the claims on these three tables:
# MAGIC
# MAGIC | Table | One row is | Columns |
# MAGIC |---|---|---|
# MAGIC | `kettlemoss_shop.bronze.events` | one line of a file | `event_id`, `event_type`, `customer_id`, `email`, `platform`, `app_version`, `page_url`, `amount`, `event_ts`, `_rescued_data`, `source_file` |
# MAGIC | `kettlemoss_shop.silver.events` | one event of a customer, as the pipeline kept it | `event_id`, `event_type`, `customer_id`, `platform`, `page_url`, `amount`, `event_ts`, `event_date` |
# MAGIC | `kettlemoss_shop.gold.daily_sales` | one day and platform | `event_date`, `platform`, `page_views`, `signups`, `purchases`, `revenue` |
# MAGIC
# MAGIC `source_file` is the name of the file a row came from, such as `events_app_2026-03-02.json`.
# MAGIC
# MAGIC Write your queries in PySpark or SQL. For SQL, delete the comments in the cell and make `%sql` its first line. Add as many cells as you need.
# MAGIC
# MAGIC Dates to know:
# MAGIC
# MAGIC - **5 March:** the staff got app version 5.0.
# MAGIC - **10 March, 02:00:** the nightly job runs for the first time, if you approve today. The tables and checkpoints from Ilse's test stay, so this run loads only the new files.
# MAGIC - **16 March:** all customers get app version 5.0.
# MAGIC - **Every Thursday:** the newsletter goes out.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Amounts
# MAGIC Start with two sentences from the table. One says that what does not fit the schema is kept in `_rescued_data`. The other says that a purchase without an amount was never paid. Look at the bronze rows behind both.
# MAGIC
# MAGIC <details>
# MAGIC <summary>First hint</summary>
# MAGIC
# MAGIC The load sets some values aside in `_rescued_data`. Does anything read them later?
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Second hint</summary>
# MAGIC
# MAGIC 1. Count the bronze rows where `_rescued_data` is filled, by event type and app version.
# MAGIC 2. Look at one of these rows. Then check who the customers behind them are.
# MAGIC 3. Count the customer purchases without an amount. Where would Ilse see that number after a nightly run?
# MAGIC
# MAGIC Count every `event_id` once. Leave the staff out only if your question is about customers.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Check your number</summary>
# MAGIC
# MAGIC The number of customer purchases without an amount in bronze ends in 75, with every `event_id` counted once.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE
# Your queries about amounts

# COMMAND ----------

# MAGIC %md
# MAGIC ### Addresses
# MAGIC The next sentence is "The email address stays in bronze." Check in silver whether that is true.
# MAGIC
# MAGIC <details>
# MAGIC <summary>First hint</summary>
# MAGIC
# MAGIC Silver has no `email` column. Can an address still be in one of the other columns?
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Second hint</summary>
# MAGIC
# MAGIC Which text columns are left in silver? Search each of them for an `@`.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Check your number</summary>
# MAGIC
# MAGIC The number of silver rows with an `@` in any text column ends in 49.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE
# Your queries about addresses

# COMMAND ----------

# MAGIC %md
# MAGIC ### Repeats
# MAGIC Then there are the events the app sends again: "These repeats are removed." Check that for the week in the tables first. Then check it for a job that runs every night.
# MAGIC
# MAGIC <details>
# MAGIC <summary>First hint</summary>
# MAGIC
# MAGIC The test loaded the files of seven nights in one run. The job would have needed seven runs.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Second hint</summary>
# MAGIC
# MAGIC Bronze has `source_file`, one per night and platform. An event that is in two files is counted in two runs.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE
# Your queries about repeats

# COMMAND ----------

# MAGIC %md
# MAGIC ### Access and the nightly run
# MAGIC Two sentences are left: the one about marketing and the analysts, and the one about the nightly job. For both, read the code again and add a number or a query result where you can.
# MAGIC
# MAGIC <details>
# MAGIC <summary>First hint</summary>
# MAGIC
# MAGIC Who needs which tables, and who can read which tables now? `SHOW GRANTS ON CATALOG kettlemoss_shop` lists who can do what.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC <details>
# MAGIC <summary>Second hint</summary>
# MAGIC
# MAGIC Go through `01_2_Clean_And_Summarize` and ask about each cell:
# MAGIC
# MAGIC - What does it do on the second night, and what after a year?
# MAGIC - What happens when something in it fails, and who hears about it?
# MAGIC
# MAGIC Then look at both notebooks: where would Ilse try out a change first?
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE
# Your queries about access and the nightly run

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. "But the numbers are right"
# MAGIC That is what Ilse will answer when you show her a problem. So work out the revenue of the same week for two other situations. Bronze and gold have all you need, so you don't have to load anything again.
# MAGIC
# MAGIC **The first total:** the week as the nightly job would have loaded it, with one night's files per run. Use what you found under "Repeats".
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint for the first total</summary>
# MAGIC
# MAGIC Which purchases would be counted twice? In bronze, count each paid customer purchase once per `source_file`.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **The second total:** the week with app 5.0 on every phone, and all files loaded in one run, as in Ilse's test. Use what you found under "Amounts".
# MAGIC
# MAGIC <details>
# MAGIC <summary>Hint for the second total</summary>
# MAGIC
# MAGIC Which purchases would be missing from the report? Add up the revenue of the ones that are left. The columns `platform` and `revenue` in gold are enough for that.
# MAGIC
# MAGIC </details>
# MAGIC
# MAGIC **Your two totals:**
# MAGIC
# MAGIC <details>
# MAGIC <summary>Check your totals</summary>
# MAGIC
# MAGIC The first total ends in .25, the second in .04.
# MAGIC
# MAGIC </details>

# COMMAND ----------

# ✏️ STUDENT EXERCISE
# Your queries for the two totals

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Your review
# MAGIC Now turn what you found into a review. There are eight problems in this pull request, and you don't need to find all of them. Give each one you found a severity:
# MAGIC
# MAGIC - **Critical:** money is wrong or missing, or personal data is open.
# MAGIC - **High:** it fails or goes wrong, and nobody is told.
# MAGIC - **Medium:** it makes every change riskier, or costs more every month.
# MAGIC - **Low:** a small cost that does not grow.

# COMMAND ----------

# MAGIC %md
# MAGIC ### The two problems you would fight for
# MAGIC Pick the two that matter most and write a full comment for each. Ilse should be able to fix them without asking you. Here is a finished comment about another pipeline, so you can see how much to write:
# MAGIC
# MAGIC > **Blocks the merge:** the costs of past months change when a price changes · critical
# MAGIC >
# MAGIC > **Place:** `03_Monthly_Costs`, the join to `price_list`
# MAGIC >
# MAGIC > **What happens:** The join uses today's price for every month. Since the price change on 1 February, 212 of 4,800 order lines in January show the wrong cost, $3,150 in total. We can undo it, because `price_history` keeps the old prices.
# MAGIC >
# MAGIC > **Fix:** Join to `price_history` and take the price that was valid on the order date.
# MAGIC >
# MAGIC > **Done when:** January matches the invoices again, and still does after the next price change.
# MAGIC
# MAGIC Your fix can differ from the one in the model review. It is fine when it passes its own "Done when".
# MAGIC
# MAGIC #### First comment
# MAGIC **Blocks the merge:** (one line: what happens) · severity
# MAGIC
# MAGIC **Place:** notebook and cell
# MAGIC
# MAGIC **What happens:** the number, from which day it does harm, whether it can be undone
# MAGIC
# MAGIC **Fix:** what to change
# MAGIC
# MAGIC **Done when:** how Ilse can check it
# MAGIC
# MAGIC #### Second comment
# MAGIC **Blocks the merge:**
# MAGIC
# MAGIC **Place:**
# MAGIC
# MAGIC **What happens:**
# MAGIC
# MAGIC **Fix:**
# MAGIC
# MAGIC **Done when:**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Everything else
# MAGIC Give every other problem one line in this table. One sentence in the first column is enough. Then decide whether the problem blocks the merge, becomes a ticket or needs nothing.
# MAGIC
# MAGIC | Finding and place | Number, if it has one | Blocks, ticket or nothing | Severity |
# MAGIC |---|---|---|---|
# MAGIC | | | | |
# MAGIC | | | | |
# MAGIC | | | | |
# MAGIC | | | | |
# MAGIC | | | | |
# MAGIC | | | | |
# MAGIC
# MAGIC ### One thing you left alone
# MAGIC Name one thing you looked at and would not change, and say why.
# MAGIC
# MAGIC **Your answer:**

# COMMAND ----------

# MAGIC %md
# MAGIC Look at your yes or no from the start again. Would you still write the same? And which of the problems did you suspect before the first query?
# MAGIC
# MAGIC Next, open `99_Model_Review`, compare it with your review and score yours. You can also stop here for today, because the tables stay.
