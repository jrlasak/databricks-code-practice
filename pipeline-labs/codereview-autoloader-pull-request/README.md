# Review an Auto Loader pull request before it goes to production

> Independent educational resource; not endorsed by Databricks, Inc. "Databricks" and "Delta Lake" are trademarks of their respective owners.

## Connect with me:

- 🔗 [LinkedIn](https://www.linkedin.com/in/jrlasak/) - Databricks projects and tips
- 📬 [Substack Newsletter](https://dataengineer.wiki/substack) - Databricks articles for data engineers
- 🌐 [DataEngineer.wiki](http://dataengineer.wiki/) - Interview prep and free Databricks practice
- 🚀 [More Practice Labs](https://dataengineer.wiki/projects) - more hands-on Databricks labs

## The problem

The total in this pull request is right to the cent. **Would you approve it?**

Kettlemoss sells teapots, kettles and tableware online in the US: about 2,100 paid orders a day, through its website and its app. You are a data engineer there. Your teammate Ilse built the pipeline for the shop's events and has moved to another team. Her pull request is open, and you are the only reviewer.

Today is Monday 9 March 2026, and marketing wants to start with the numbers today. The merge starts the nightly job. Approve today, and it runs for the first time on Tuesday 10 March at 02:00, with nobody watching.

The pipeline gives correct results, and that is not a trick: you'll run it and see for yourself. Your job is to decide whether it is ready for production, and to show why.

## The pull request

> **Load shop events and publish daily sales**
>
> - `01_1_Load_Events` loads the JSON files with Auto Loader into `bronze.events`. What does not fit the schema is kept in `_rescued_data`.
> - `01_2_Clean_And_Summarize` cleans the events into `silver.events` and writes `gold.daily_sales`, one row per day and platform.
> - The app sends an event again when it gets no answer. These repeats are removed.
> - A purchase without an amount was never paid and is left out. So are staff orders.
> - The email address stays in bronze. Marketing and the analysts can work with everything after bronze.
>
> **Tested:** loaded the week of 2 to 8 March in one run, 14 files. `gold.daily_sales` matches the shop's own sales report for every day, to the cent. The week adds up to $900,218.87.
>
> **After the merge:** a job runs both notebooks every night at 02:00.

## The shop and its data

The website and the app write their events to JSON files, and every night brings one file from each of them.

The app is changing at the moment. The staff have had version 5.0 on their phones since 5 March, and all customers get it on Monday 16 March. The shop also sends a newsletter every Thursday.

One line of a file is one event:

| Column | Type in the schema | What it is |
|---|---|---|
| `event_id` | STRING | id the app or the website gives the event. The same id again means the same event again |
| `event_type` | STRING | `view`, `click`, `signup` or `purchase` |
| `customer_id` | BIGINT | every event has one, because only signed-in customers are tracked. Below 1000: staff accounts |
| `email` | STRING | address of the account |
| `platform` | STRING | `app` or `web` |
| `app_version` | STRING | `4.9.0` or `5.0.0`, empty on the web |
| `page_url` | STRING | page the event happened on |
| `amount` | DECIMAL(10,2) | what was paid in USD. Only purchases have one |
| `event_ts` | TIMESTAMP | when it happened, in UTC |

The company, the customers and their addresses are made up.

## Is it for you?

It is, if you have written pipelines before:

- **Level:** mid-level engineers who want to review like a senior.
- **What you should know:** PySpark or SQL, Delta tables, and roughly what Auto Loader and a checkpoint do.
- **Time:** about 2.5 hours, best in two sittings. Stop after part 3 of `02_Review_Template` and write your review the next day. Nothing keeps running, and the tables stay.

**After this lab** you can go through a pull request claim by claim. For each claim you ask what the test showed, and you answer with a number from the data. You can also say what blocks a merge, what can wait and what to leave alone.

## How to start

Set up first, then run the pipeline:

1. **Create a Databricks account**
   - Sign up for a [Databricks Free Edition account](https://www.databricks.com/learn/free-edition) if you don't already have one.

2. **Import this repository to Databricks**
   - Click **Workspace** in the sidebar, open your home folder, then click **Create > Git folder**.
   - Paste `https://github.com/jrlasak/databricks-code-practice` as the URL and click **Create Git folder**.
   - This lab is the folder `codereview-autoloader-pull-request`, under `pipeline-labs`.
   - For more details, see the Databricks documentation: [Git folders in Databricks](https://docs.databricks.com/aws/en/repos/).

3. **Turn off AI code suggestions**

   > ⚠️ **Before you start**: Disable AI code suggestions in your Databricks workspace.
   > Open your profile menu, go to **Settings → Developer**, and under **Code Editor** turn **OFF**:
   > - **Automatic Genie Code Autocomplete**
   > - **Autocomplete as you type**
   >
   > You learn more from the queries you write yourself.

4. **Run the setup**
   - Open the lab's `notebooks/` folder, attach `00_Setup_Environment` to **Serverless** compute and choose **Run all**.
   - Read the pull request above again while it runs. When the setup is done, it has printed `Files landed: 14`.

5. **Run the pipeline**
   - Run `01_1_Load_Events`, then `01_2_Clean_And_Summarize`. The last cell shows 14 rows and the total from the pull request.

6. **Read the code**
   - Read both notebooks the way you read a colleague's pull request. Then open `02_Review_Template`.

**And an AI assistant?** Paste the code into one if you like: it can name most of the problems. You still have to show which of them really happen, from which day, and what they cost.

## The notebooks

Work through them in this order:

| Notebook | Minutes | What you do |
|---|---|---|
| `00_Setup_Environment` | 15, including this README and the import | makes the catalog and writes the 14 files |
| `01_1_Load_Events`, `01_2_Clean_And_Summarize` | 15 | the pull request: run it, then read it |
| `02_Review_Template` | 95 | test the claims, work out the week's revenue for two other situations, write your review |
| `99_Model_Review` | 25 | compare with a senior's review and score yours. It holds all the answers, so open it last |

`variables` and `data_generator` are pulled in by the setup. `data_generator` shows what is in the files: open it after your review.

## What your score means

You score your own review at the end, in `99_Model_Review`. The most you can get is 16 points:

- **10 or more:** senior, if you have a number for at least two of the critical problems. Without that, strong mid-level.
- **7 to 9.5:** strong mid-level.
- **4 to 6.5:** growing.
- **Under 4:** read the model review again.

Most findings count in full only with a number you queried, so note yours as you go.

## When you get stuck

Two things can hold you up:

- **A claim you can't test?** In `02_Review_Template`, every part with queries has folded hints.
- **Tables changed or gone?** Run `00_Setup_Environment` again, then both pipeline notebooks. Your review stays as it is.

## Clean up

When you are done, run this in a SQL cell of any notebook. It removes the catalog with every table and file of this lab:

```sql
DROP CATALOG IF EXISTS kettlemoss_shop CASCADE;
```
