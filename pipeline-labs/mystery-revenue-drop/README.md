# The Revenue Drop

> Independent educational resource; not endorsed by Databricks, Inc. "Databricks" and "Delta Lake" are trademarks of their respective owners.

## Author

<img src="https://dataengineer.wiki/download/profilepicture.jpg" alt="Jakub Lasak" width="80" style="border-radius: 50%;" />

**Jakub Lasak** - Databricks Data Engineer (ex-Uber). I write about the Databricks skills that interviews test and production work needs.

- 🔗 [LinkedIn](https://www.linkedin.com/in/jrlasak/) - Databricks projects and tips
- 📬 [Substack Newsletter](https://dataengineer.wiki/substack) - Databricks guides for data engineers
- 🌐 [DataEngineer.wiki](https://dataengineer.wiki/) - Interview prep and free Databricks practice
- 🚀 [More Practice Labs](https://dataengineer.wiki/projects) - more hands-on Databricks labs

---

## Incident report

| | |
|---|---|
| **Severity** | P1 |
| **Reported** | Thursday 5 March 2026, 09:15 UTC |
| **Reported by** | Maren Holt, VP of Sales |
| **On call** | you, data engineer at Tansyfold Walls |

> Revenue on the dashboard is down 40% since yesterday. Nobody here can explain it, and I present these numbers at 10:00. Is this real?

**The company.** Tansyfold Walls sells wallpaper online in the UK. About 1,200 orders a day come in through the website, the app and the phone. An ordinary weekday brings in about £130,000 of revenue. Many people order a free sample before they buy rolls. A sample is one of those 1,200 orders, but its total is £0.00 and it never counts as revenue.

**The impact.** Maren has to show her numbers in 45 minutes, and nobody can tell her yet whether the dashboard is right.

**What is known:**

- The dashboard reads `gold.daily_revenue`, which is refreshed at eight minutes past every hour.
- Every run of the three jobs that feed the dashboard has ended with `SUCCEEDED` since Tuesday (174 runs).
- Nobody changed the code of these jobs this week.
- One other job failed on Tuesday night and was run again.
- The code of the jobs is not in the lab, so you cannot look it up.

**What you have to find out:**

1. What broke?
2. When?
3. Why?
4. How do you fix it?

## The tables

Six tables in the catalog `tansyfold_walls` hold everything you need to answer these questions. You write your queries in `01_Investigation`, which also describes the tables.

## What you will be able to do

When the case is closed, you will be able to do four things at work:

- Go from a wrong number on a dashboard back through the tables behind it, and find the place where it goes wrong.
- Use a table's history as evidence: who changed what, and when.
- Prove a cause by comparing the orders it should have hit with the orders it should have left alone. Clear a suspect that only looks guilty.
- Repair the data, and say what your cause does not explain.

The lab fits two sections of the Databricks Certified Data Engineer Professional exam: "Monitoring and Alerting" and "Debugging and Deploying".

## Time

**You need about 95 minutes to find and prove the cause, setup included. Repairing a copy of the orders table and writing the report takes about 50 more.**

You don't have to do it in one sitting. Two good places to stop are after your message to Maren, about 40 minutes in, and after checkpoint 4, when the cause is proven. The tables stay as they are.

## What you need

You need a workspace and some everyday SQL:

- A Databricks workspace where you are allowed to create a catalog. The [Free Edition](https://www.databricks.com/learn/free-edition) is enough. A company workspace often does not allow it.
- Joins, `GROUP BY` and `CASE`, and one `MERGE` for the repair.

> ⚠️ **Before you start**: Disable AI code suggestions in your Databricks workspace.
> Open your profile menu, go to **Settings → Developer**, and under **Code Editor** turn **OFF**:
> - **Automatic Genie Code Autocomplete**
> - **Autocomplete as you type**
>
> The lab trains you to find the cause yourself, and a suggested query takes that away.

## How to start

With the suggestions off, take these four steps in order:

1. In your workspace, open your home folder and click **Create → Git folder**. Paste this repository's URL.
2. Open this lab's `notebooks` folder and run all cells of `00_Setup_Crime_Scene`. Read the incident report again while it runs. The last cell prints `Ready. Open 01_Investigation.`
3. Work through `01_Investigation`, one cell at a time.
4. Repair the data and write the report in `02_Incident_Report`.

Leave `data_generator.py` closed, and `02_Incident_Report` too until you have proven the cause: reading either one ends the mystery.

**If the setup stops with an error or prints `Not ready`,** run the notebook again from the top. That is safe: it rebuilds the six tables and leaves the schema `repair` alone. In two cases, running it again does not help:

- The error says you have no permission to create a catalog: use the Free Edition instead.
- It fails twice on Free Edition: you may have reached the daily compute limit. Try again tomorrow.

**If you get stuck,** run the two hints under the checkpoint. Still stuck? Open only the matching part of `99_Solution`.

**When you are done,** `DROP CATALOG tansyfold_walls CASCADE` removes everything the lab made, your repair included.
