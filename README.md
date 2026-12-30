# Databricks Code Practice

### Get fluent in Databricks by typing, not watching.

**180 exercises, 4 production-grade pipeline labs, a mystery lab, a challenge lab, a code review lab, and 2 deep-dives. All on Databricks Free Edition.**

Clone once, import into Databricks, pick a folder. Exercises fail loud until your code is right; labs ship with synthetic data so you build production-style pipelines, not toy ones.

---

## Author

**Jakub Lasak** - Databricks Data Engineer (ex-Uber). I write about the Databricks work that gets you hired and promoted.

- [LinkedIn](https://www.linkedin.com/in/jrlasak/) (16.5K followers) - Databricks projects and tips
- [Substack](https://dataengineer.wiki/substack?utm_source=github&utm_medium=readme&utm_campaign=databricks-code-practice) - Newsletter for data engineers, 5.5K subscribers
- [Podcast](https://dataengineer.wiki/podcast?utm_source=github&utm_medium=readme&utm_campaign=databricks-code-practice) - Databricks and data engineering, on Spotify, Apple, and YouTube
- [DataEngineer.wiki](https://dataengineer.wiki?utm_source=github&utm_medium=readme&utm_campaign=databricks-code-practice) - Interview prep and free Databricks practice

> **Prepping for interviews?** Writing code is one half of the battle - knowing the questions that actually come up is the other. [Databricks Interview Prep](https://dataengineer.wiki/interview-prep?utm_source=github&utm_medium=readme&utm_campaign=databricks-code-practice) is where I keep the questions and answers for junior, mid and senior Databricks interviews, all levels in one place.

## What's Inside

Fluency comes from reps, not reading. Three structured paths:

- **`exercises/`** - focused reps on a single concept. LeetCode-style, 5-20 min each.
  - New: live interview rounds. A short question with something missing, a clock and follow-ups. 70-90 min per round.
- **`pipeline-labs/`** - end-to-end medallion pipelines on a business scenario. 2-3 hours each.
  - A mystery lab. Find out why the numbers are wrong, from the data alone. About 2.5 hours.
  - A challenge lab. You get objectives instead of steps, and a notebook that checks your pipeline. About 1.5 hours, plus an optional hour.
  - New: a code review lab. Decide whether a colleague's pipeline is ready for production. About 2.5 hours.
- **`deep-dives/`** - go deep on a single topic, hands-on, end to end. 1-3 hours each.

|               | Exercises                                  | Pipeline Labs                                                    | Deep-Dives                                              |
| ------------- | ------------------------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------- |
| **Format**    | Single notebook, one TODO per exercise     | Multi-notebook guided project                                    | Single-topic deep investigation                         |
| **Time**      | 5-20 min per exercise                      | 3-8 hours per lab                                                | 1-5 hours                                               |
| **Scope**     | One concept (MERGE, window functions, ...) | End-to-end project (ingestion -> bronze -> silver -> gold)       | One topic, hands-on in depth                            |
| **Narrative** | None. "Given table X, write..."            | Business scenario. "You're building a streaming pipeline for..." | Focused. "Go deep on one topic, end to end."            |
| **Order**     | Pick any, skip around                      | Sequential notebooks that build on each other                    | Sequential; each step layers on the last                |
| **Goal**      | Drill a skill until it's automatic         | See how concepts fit in a real project                           | Build real, hands-on command of one topic               |

## Catalog

### Exercises (`exercises/`)

<!-- TOPICS-START -->

| Topic                               | Notebooks | Exercises | Description                                                                                                                          |
| ----------------------------------- | --------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| [Delta Lake](exercises/delta-lake/) | 6         | 51        | MERGE operations, time travel, schema enforcement, OPTIMIZE, liquid clustering, change data feed                                     |
| [ELT](exercises/elt/)               | 7         | 53        | Spark SQL joins, window functions, PySpark transformations, Auto Loader, batch ingestion, medallion architecture, complex data types |
| [Streaming](exercises/streaming/)   | 6         | 44        | Structured Streaming basics, windowed aggregations & watermarks, stream-static joins, stream-stream joins, foreachBatch patterns, checkpointing & recovery |
| [Live Interview Rounds](exercises/live-interview/) | 4 | 32 | Live coding round of a data engineer interview, write the query against the clock, answer follow-ups, explain why another team has a different number |

**Total: 23 notebooks, 180 exercises**

<!-- TOPICS-END -->

More exercise topics are coming.

### Pipeline Labs (`pipeline-labs/`)

Multi-notebook, end-to-end medallion pipelines with a business scenario. Each runs 2-3 hours and ships with a synthetic data generator.

| Lab                                                                      | What You Build                                                                                       | Focus                                                                                         |
| ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| [Apparel Retail 360 (Lakeflow)](pipeline-labs/apparel-streaming/) | End-to-end retail analytics pipeline on Lakeflow Spark Declarative Pipelines with a full medallion architecture. | Lakeflow Spark Declarative Pipelines, Medallion, SCD Type 2, Streaming, Data Quality Expectations |
| [Fintech Transaction Monitoring](pipeline-labs/fintech-monitoring/)      | Real-time fraud-monitoring pipeline for a payment processor handling 500K+ transactions/day.         | Structured Streaming, Rescued Data, Watermarked Dedup, Stream-Static Joins, Liquid Clustering |
| [DE Associate Certification Prep](pipeline-labs/de-associate-cert-prep/) | Production-grade pipeline drilling the core topics of the Databricks Data Engineer Associate cert. | Auto Loader, COPY INTO, Medallion, SCD2, Jobs, Unity Catalog                                  |
| [PySpark Developer Cert Prep](pipeline-labs/pyspark-cert-zenith/)        | E-commerce analytics pipeline covering six of the seven Spark Developer Associate exam sections.           | DataFrame API, Structured Streaming, Data Skew, Performance Tuning                            |

### Mystery Labs (`pipeline-labs/`)

Something went wrong in a company's tables, and you find out what. You get an incident report, the tables, a few checkpoints, and hints when you are stuck. The queries are yours.

| Lab | The Case | Focus |
| --- | -------- | ----- |
| [The Revenue Drop](pipeline-labs/mystery-revenue-drop/) | Revenue on the dashboard is down 40%, every job that feeds it succeeded, and Sales presents at 10:00. Find out what broke, prove it with queries and test your repair on a copy. | Table history, joins, comparing affected and unaffected orders, `MERGE` |

### Challenge Labs (`pipeline-labs/`)

You get the problem, the raw files and the objectives. How you build it is up to you.

| Lab | The Problem | Focus |
| --- | ----------- | ----- |
| [Safe to Run Again](pipeline-labs/challenge-rerun-safe-pipeline/) | Last night's job stopped halfway, somebody ran it again, and every account owed twice as much. Build the job so that anybody can run it again. You get four objectives and no steps, and a notebook checks your result. | Auto Loader, `COPY INTO`, `MERGE`, Delta tables |

### Code Review Labs (`pipeline-labs/`)

You get a colleague's pull request that works. You decide whether it is ready for production, and you back your review with numbers from the data.

| Lab | The Pull Request | Focus |
| --- | ---------------- | ----- |
| [Review an Auto Loader Pull Request](pipeline-labs/codereview-autoloader-pull-request/) | The total is right to the cent, and the merge starts the nightly job. Would you approve it? Test the claims, write your review, then compare it with a senior's and score yours. | Auto Loader, checkpoint, pull request, production |

### Deep-Dives (`deep-dives/`)

Single-topic labs that go deep on one technique or capability - hands-on, end to end.

| Lab                                                                    | What You Build                                                                              | Focus                                                                     |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| [6 Delta Optimization Techniques](deep-dives/optimization-techniques/) | Measure files and bytes read on partitioned, Z-Ordered and Liquid Clustered copies of a 10M-row, 2,000-file sales table, then run OPTIMIZE, auto compaction and VACUUM and read what each one changed in the table history. | Partitioning, Z-Order, Liquid Clustering, OPTIMIZE, Auto Compaction, Deletion Vectors, VACUUM |
| [Build a Genie Agent](deep-dives/genie-sales-analytics/) | Stand up a Databricks Genie Agent on a retail star schema (joins, SQL expressions, 8 example queries, 3 Unity Catalog functions), score it with a 10-question benchmark, then embed it in an AI/BI dashboard. | Genie Agent, Unity Catalog Functions, Star Schema, Benchmarks, AI/BI Dashboards |

## How to Use

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition) (free, no credit card)
2. Clone or import this repo into Databricks (Workspace -> Create -> Git folder)
3. Open the folder you want. For exercises, open any numbered notebook in a topic folder (it sets up its own data). For pipeline labs and deep-dives, open the lab's README and follow it.

Everything runs on Free Edition: serverless compute, Unity Catalog, Delta Lake. No cloud account, no cluster config.

## Which Should I Start With?

- **New to Databricks?** Start with [DE Associate Cert Prep](pipeline-labs/de-associate-cert-prep/) - broadest fundamentals.
- **Want quick reps on a specific concept?** [Delta Lake exercises](exercises/delta-lake/), [ELT exercises](exercises/elt/), or [Streaming exercises](exercises/streaming/) - drill one concept at a time.
- **Comfortable with batch, new to streaming?** Start with [Streaming exercises](exercises/streaming/) for atomic concept drills, then [Apparel Lakeflow](pipeline-labs/apparel-streaming/) and [Fintech Monitoring](pipeline-labs/fintech-monitoring/) for end-to-end pipelines.
- **Have a coding interview soon?** [Live interview rounds](exercises/live-interview/) - pick the round for your level, one evening each.
- **Preparing for a cert?** [DE Associate](pipeline-labs/de-associate-cert-prep/) or [Spark Developer Associate](pipeline-labs/pyspark-cert-zenith/).
- **Already shipping pipelines, want to go deeper on performance?** [Delta Optimization Techniques](deep-dives/optimization-techniques/).
- **Want to build a pipeline without steps to follow?** [Safe to Run Again](pipeline-labs/challenge-rerun-safe-pipeline/) - a nightly job that anybody can run again.
- **Want to review pipelines like a senior?** [Review an Auto Loader Pull Request](pipeline-labs/codereview-autoloader-pull-request/) - the total is right, and you still have to decide.
- **Want to practice debugging production data?** [The Revenue Drop](pipeline-labs/mystery-revenue-drop/) - revenue is down 40%, and every job behind the dashboard succeeded.
- **Want to ship natural-language analytics (Genie / AI/BI)?** [Build a Genie Agent](deep-dives/genie-sales-analytics/) - connect Genie to a star schema, benchmark its answers against ground-truth SQL, embed it in a dashboard.

## Stay in the Loop

New exercises and labs ship regularly. Follow on [LinkedIn](https://www.linkedin.com/in/jrlasak/) or subscribe to the [Substack newsletter](https://dataengineer.wiki/substack?utm_source=github&utm_medium=readme&utm_campaign=databricks-code-practice) to be notified when new content drops.

## Changelog

- **30 December 2026** - New code review lab: [Review an Auto Loader Pull Request](pipeline-labs/codereview-autoloader-pull-request/) - the pipeline gives the right total. Decide whether it is ready for production.
- **30 December 2026** - New exercise topic: [Live Interview Rounds](exercises/live-interview/) - practise the live coding round in 4 notebooks: 12 interview tasks and 20 short checkpoints, in SQL and PySpark.
- **30 December 2026** - New challenge lab: [Safe to Run Again](pipeline-labs/challenge-rerun-safe-pipeline/) - build a nightly job that charges nobody twice when it runs again.
- **29 December 2026** - New mystery lab: [The Revenue Drop](pipeline-labs/mystery-revenue-drop/) - revenue on the dashboard is down 40%, and every job that feeds it succeeded.
- **3 June 2026** - New deep-dive: [Build a Genie Space](deep-dives/genie-sales-analytics/) - natural-language analytics on a retail star schema, with a regression benchmark and an embedded AI/BI dashboard.
- **2 June 2026** - New exercise topic: [Streaming](exercises/streaming/) - 45 LeetCode-style reps across 6 notebooks (Structured Streaming, watermarks, stream-static & stream-stream joins, foreachBatch, checkpointing).
- **18 April 2026** - Consolidated into one repo: 4 pipeline labs and the first deep-dive (Delta optimization) joined the original Delta Lake + ELT exercises.
- **7 April 2026** - Initial release: Delta Lake + ELT exercises.

## Feedback

Found an exercise that can't be solved as written? That's the most useful thing you can report - [open an issue](../../issues/new/choose). Suggestions for new topics welcome too.

Finished an exercise and want to keep your work? Fork the repo - your solutions stay in your fork. Please don't open a PR with solved TODO cells; it deletes the exercise for everyone else. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[CC BY-SA 4.0](LICENSE). In plain terms:

- **Use it, fork it, adapt it, teach from it** - at work, in a study group, on your blog, in a bootcamp, in paid training. Commercial use of the material is fine (Free Edition itself is for non-commercial use, so paid training runs on a paid Databricks workspace).
- **Credit it clearly.** Name this repo and link back, visibly enough that your audience knows where the exercises came from. Don't pass them off as your own material.
- **Share adaptations under the same terms.** If you publish a modified version, it carries this license too - so nobody can republish the exercises under stricter terms.

Using this in paid training or a course? Go ahead - just keep the attribution obvious. I'd genuinely like to hear about it: [say hi](https://www.linkedin.com/in/jrlasak/).

---

> **Disclaimer**: This is an independent educational resource created by Jakub Lasak. Not affiliated with, endorsed by, or sponsored by Databricks, Inc. "Databricks" and "Delta Lake" are trademarks of their respective owners.
