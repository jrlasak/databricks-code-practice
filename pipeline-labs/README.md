# Pipeline Labs

End-to-end medallion pipelines you build over 2-3 hours. Each lab ships with a realistic business scenario, a synthetic data generator, and numbered notebooks you work through in order (ingestion -> bronze -> silver -> gold).

Same structure you'd ship in production - just scoped so you can finish it in an afternoon.

## Labs

| Lab | What You Build | Focus |
|---|---|---|
| [Apparel Retail 360 (Lakeflow)](apparel-streaming/) | End-to-end retail analytics pipeline on Lakeflow Spark Declarative Pipelines with a full medallion architecture. | Lakeflow Spark Declarative Pipelines, Medallion, SCD Type 2, Streaming, Data Quality Expectations |
| [Fintech Transaction Monitoring](fintech-monitoring/) | Real-time fraud-monitoring pipeline for a payment processor handling 500K+ transactions/day. | Structured Streaming, Rescued Data, Watermarked Dedup, Stream-Static Joins, Liquid Clustering |
| [DE Associate Certification Prep](de-associate-cert-prep/) | Production-grade pipeline drilling the core topics of the Databricks Data Engineer Associate cert. | Auto Loader, COPY INTO, Medallion, SCD2, Jobs, Unity Catalog |
| [PySpark Developer Cert Prep](pyspark-cert-zenith/) | E-commerce analytics pipeline covering six of the seven Spark Developer Associate exam sections. | DataFrame API, Structured Streaming, Data Skew, Performance Tuning |

## Mystery labs

You don't build a pipeline here. You find out why its numbers are wrong. The folder looks a little different too: start with the lab's `README.md`, and open the solution notebook last.

| Lab | The Case | Focus |
|---|---|---|
| [The Revenue Drop](mystery-revenue-drop/) | Revenue on the dashboard is down 40%, every job that feeds it succeeded, and Sales presents at 10:00. Find out what broke, prove it with queries and test your repair on a copy. | Table history, joins, comparing affected and unaffected orders, `MERGE` |

## Challenge labs

You get the problem, the raw files and the objectives, but no steps. Start with the lab's `README.md`, and open `98_Solution` only when a hint did not help.

| Lab | The Problem | Focus |
| --- | ----------- | ----- |
| [Safe to Run Again](challenge-rerun-safe-pipeline/) | Last night's job stopped halfway, somebody ran it again, and every account owed twice as much. Build the job so that anybody can run it again. You get four objectives and no steps, and a notebook checks your result. | Auto Loader, `COPY INTO`, `MERGE`, Delta tables |

## Code review labs

You get a colleague's pull request that works. You decide whether it is ready for production, and you back your review with numbers from the data.

| Lab | The Pull Request | Focus |
| --- | ---------------- | ----- |
| [Review an Auto Loader Pull Request](codereview-autoloader-pull-request/) | The total is right to the cent, and the merge starts the nightly job. Would you approve it? Test the claims, write your review, then compare it with a senior's and score yours. | Auto Loader, checkpoint, pull request, production |

Start with the lab's `README.md`, and open `99_Model_Review` last: it holds all the answers.

## Folder layout

Each lab is self-contained:

```
{lab}/
  00_Setup_Environment.py        # Run once - creates catalog/schemas and seeds data
  01_*.py, 02_*.py, ...          # Numbered notebooks, work through in order
  data_generator.py              # Synthetic data (no external services needed)
  README.md                      # Business scenario + walkthrough
```

## Which one to start with?

- **Comfortable with batch, new to streaming?** [Apparel Lakeflow](apparel-streaming/), then [Fintech Monitoring](fintech-monitoring/).
- **Preparing for the DE Associate cert?** [DE Associate Cert Prep](de-associate-cert-prep/).
- **Preparing for the Spark Developer Associate cert?** [PySpark Cert Zenith](pyspark-cert-zenith/).
- **Want to build a pipeline without steps to follow?** [Safe to Run Again](challenge-rerun-safe-pipeline/).
- **Want to review pipelines like a senior?** [Review an Auto Loader Pull Request](codereview-autoloader-pull-request/).
- **Want to practice debugging?** [The Revenue Drop](mystery-revenue-drop/).
- **New to Databricks entirely?** [DE Associate Cert Prep](de-associate-cert-prep/) - broadest fundamentals.

## How to run

1. Open the lab folder you want.
2. Read its `README.md` for the full business scenario and walkthrough.
3. Run `00_Setup_Environment.py` once - creates the catalog, schemas, and seeds data.
4. Work through the numbered notebooks in order.

All on Databricks Free Edition. Serverless compute, Unity Catalog, Delta Lake. No cloud account, no cluster config.
