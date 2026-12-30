# Build an ingestion pipeline that anybody can run again on any night

> Independent educational resource; not endorsed by Databricks, Inc. "Databricks" and "Delta Lake" are trademarks of their respective owners.

## Connect with me:

- 🔗 [LinkedIn](https://www.linkedin.com/in/jrlasak/) - Databricks projects and tips
- 📬 [Substack Newsletter](https://dataengineer.wiki/substack) - Exclusive content for Data Engineers
- 🌐 [DataEngineer.wiki](http://dataengineer.wiki/) - Interview prep and free Databricks practice
- 🚀 [More Practice Labs](https://dataengineer.wiki/projects) - more hands-on Databricks labs

## The problem

Tallyquay turns usage events into invoices for 400 customer accounts. Last night the new job ran for the first time. It stopped halfway, somebody ran it again, and this morning every one of those accounts owed twice as much. The second run was green.

**Can you run last night's job again without checking anything first?** Build the notebook where the answer is yes.

You are the data engineer who owns that notebook. Tallyquay's customers are companies. Those companies have accounts that pay for what they use, and Tallyquay does the invoicing. The customers' servers report what each account used: API calls, stored GB, sent emails. Every night the job turns those reports into what each account owes per day. Invoices become final on the 5th of the following month. Until then, what an account owes for a day can still change.

This is a challenge. You get objectives, raw files and a notebook that checks your result. There are no steps to follow, and the data has problems.

## Is it for you?

Check these three points first:

- **Level:** mid. You have written pipelines before, and here you choose the tools yourself.
- **What you should know:** PySpark or SQL, Delta tables, `MERGE`, and Auto Loader or `COPY INTO`.
- **Time:** about 1.5 hours. You are done when `99_Validate` shows all four objectives as `passed`. A second part of about 1 hour follows if you want it: a change request and three questions. It gives you a design decision to explain in an interview: what you chose, what you rejected and which number decided it.

After this lab you can read a job's code and say whether it is safe to run again.

## The four objectives

Your notebook is safe to run again when four things are true. A delivery is one night of files: you start with delivery 1, the job's first night, and two more follow.

| # | What has to be true |
|---|---|
| 1 | Every row of the files is loaded into `bronze_usage` once, however often the load runs |
| 2 | `silver_usage` holds one row for each event that can go on an invoice |
| 3 | After the second delivery, `silver_usage` shows each event with the quantity the account should be billed for now |
| 4 | A third delivery comes, the job stops halfway and somebody runs it again. Afterwards nothing is missing, and nothing changed that should not have |

`01_Your_Solution` has the exact wording and a folded hint for each. You also get the query for the last table, `gold_daily_charges`.

## The data

Every night, four Parquet files arrive in a volume the setup makes for you. They hold usage events and credits, which are money given back. `01_Your_Solution` describes every column, and `notebooks/variables.py` holds the paths and names.

## How to start

Five steps take you from sign-up to your first cell:

1. **Create a Databricks account**
   - Sign up for a [Databricks Free Edition account](https://www.databricks.com/learn/free-edition) if you don't already have one.

2. **Import this repository to Databricks**
   - If you want to keep your solution on GitHub and show it, fork the repository first and import your fork.
   - Click **Workspace** in the sidebar, open your home folder, then click **Create > Git folder**.
   - Paste the GitHub URL of the repository and click **Create Git folder**.
   - For more details, see the Databricks documentation: [Git folders in Databricks](https://docs.databricks.com/aws/en/repos/).

3. **Turn off AI code suggestions**

   > ⚠️ **Before you start**: Disable AI code suggestions in your Databricks workspace.
   > Open your profile menu, go to **Settings → Developer**, and under **Code Editor** turn **OFF**:
   > - **Automatic Genie Code Autocomplete**
   > - **Autocomplete as you type**
   >
   > This lab is designed to build muscle memory: auto-completions defeat the purpose.

4. Open the `notebooks/` folder of this lab, attach `00_Setup_Environment` to **Serverless** compute and choose **Run all**.
5. Open `01_Your_Solution` and start with Objective 1.

## The notebooks

You write code in one notebook. The others set up, land files and check your work.

| Notebook | What it is for |
|---|---|
| `00_Setup_Environment` | makes the catalog and lands delivery 1 |
| `01_Your_Solution` | your nightly job, with all your code |
| `02_Next_Delivery` | lands delivery 2 or 3 |
| `99_Validate` | checks your notebook, as often as you like |
| `98_Solution` | a worked solution of the four objectives. Open it when the hint did not help, and again when you are done |
| `variables`, `data_generator` | pulled in by the others. `data_generator` plants the problems: open it when all four objectives pass |

`99_Validate` takes about 2 minutes for delivery 1 alone, and about 5 to 10 minutes for all three. It empties your tables and builds them again with your notebook. It never touches your code.

## When you get stuck

Find the line that fits:

- **An objective does not work out?** Open its hint first, then the solution of that one objective in `98_Solution`.
- **Lost track?** Run `00_Setup_Environment` again. You start over with delivery 1, and your code stays as it is.
- **Stopping for tonight?** The best place is after Objective 2. Before you stop, run `99_Validate` with `1` in its `deliveries` field: it tells you whether both objectives hold so far.
- **Back for a second evening?** Your tables are still there, so do not run the setup again. Reread your silver cell, then land delivery 2 with `02_Next_Delivery`.

## Clean up

When you are done, run this in a SQL cell of any notebook. It removes the catalog with every table and file of this lab:

```sql
DROP CATALOG IF EXISTS tallyquay_billing CASCADE;
```
