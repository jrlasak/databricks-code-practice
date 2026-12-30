# Live interview rounds

Practise the live coding round of a data engineer interview. You get a short question with something missing. Write down what you'd ask, and the notebook shows the interviewer's answers. Then write the query against the clock, answer follow-ups and explain why another team has a different number. It all runs on Databricks Free Edition.

The questions are written for practice, not taken from a real interview.

## The four rounds

Each round is one notebook with three exercises, enough for one evening.

| Round | Level | Time | Exercises |
|---|---|---|---|
| 1 | easy to medium | ~70 min | 1. Sales per region in March<br>2. Orders that are still open<br>3. The mailing list for tomorrow (PySpark) |
| 2 | medium | ~80 min | 1. Customers who don't buy from us any more<br>2. Revenue per product category (PySpark)<br>3. Customers and average order per store, with a total |
| 3 | medium | ~80 min | 1. The two best products in each category<br>2. Daily sales compared with the day before<br>3. The day each customer reached gold status (PySpark) |
| 4 | hard | ~90 min | 1. Sales per product from the app's JSON orders (PySpark)<br>2. Customers who were charged twice<br>3. Website visits per day |

Solve the exercises not marked PySpark in either SQL or PySpark.

## Which exercises for you

You don't have to do all twelve: pick what fits you.

- **Only ten minutes?** Exercise 2 of round 1.
- **Two evenings:** Exercise 1 of round 1, Exercises 1 and 2 of round 3, then Exercise 1 of round 4.
- **Already solved the ELT exercises in this repo?** Do Exercises 2 and 3 of round 2, Exercises 2 and 3 of round 3 and Exercise 2 of round 4.
- **Senior and short of time:** round 4, then Exercise 3 of round 2 and Exercise 3 of round 3.

## How to start

Once you've picked a round, open it in Databricks:

1. Import this repo into Databricks as a Git folder.
2. Open the notebook of your round, for example `01_round-1`.
3. Run the set-up cells at the top. The first one prints `00_Setup complete`. Then start with any exercise.

Stuck on an exercise? For a first hint, run `hint()` in a new cell with the exercise number, like `hint(2)` for Exercise 2. More hints and the solutions are in `solutions/`, one notebook per round. Leave `setup/` closed until you're done: it gives away the interviewer's answers.

For interview questions you answer in words, by level, see [Interview Prep](https://dataengineer.wiki/interview-prep).
