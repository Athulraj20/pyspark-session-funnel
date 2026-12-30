# PySpark | Ordered checkout funnels

A shopper who pays before adding a product to the cart should not count as a conversion for that cart. This exercise reconstructs sessions from unordered click events and checks the sequence of actions.

**Try the edge case** — [What happens when a late event joins two sessions?](FIELD-NOTE.md) · Reproducible Python exercise

## Scale lab

Run `python scale.py` after setup. Two partition layouts must produce identical totals. Of 100,000 visitors, 75,000 have a payment event but only 50,000 pay after adding. Ignoring order overstates conversion by 25 percentage points. The replay introduces 30,000 duplicate rows. The generated exit events are neutral.

```mermaid
flowchart LR
  N0["330k events"]
  N1["Exact replay removal"]
  N2["Session windows"]
  N3["Ordered stages"]
  N4["Partition invariance"]
  N0 --> N1 --> N2 --> N3 --> N4
```

## Run

Use Python 3.10 to 3.12 with Java 17. In a clean virtual environment run

```sh
python -m pip install pyspark==3.5.6
python funnel.py
```

The script uses local Spark with two workers and synthetic SQL values. It performs no external reads or writes.

## Read the output

| Visitor | Session | Viewed | Added after view | Paid after add |
|---|---:|---:|---:|---:|
| A | 1 | 1 | 1 | 1 |
| A | 2 | 1 | 0 | 0 |
| B | 1 | 1 | 1 | 0 |
| C | 1 | 1 | 1 | 1 |

Two of four viewing sessions convert. B paid before adding. C waits exactly 30 minutes and stays in session. A waits 31 minutes and starts over. An exact duplicate must leave all four results unchanged.

## Engineering decisions

- Partition windows by visitor. Sort on event minute and source sequence to break ties.
- Start a session when the prior gap exceeds 30 minutes. Track progress with cumulative flags using only earlier rows.
- Run with `--plan` to inspect shuffles. In production, monitor hot visitor IDs and recompute affected sessions for late events. Salting the visitor key blindly would split ordered histories.
- The input assumes non-null IDs and unique source sequence per visitor except exact duplicates. This measures session-level conversion across products. Product attribution would require a separate key.

## Portfolio summary

Implemented ordered funnel analytics in PySpark using partitioned windows and deterministic event ordering. Validated retries, timestamp ties and the inactivity threshold on a synthetic clickstream.

All results use synthetic data. No production impact is claimed. Built for [Analyticliya](https://analyticliya.in/free-practice-tests).

## Execution evidence

Local Apache Spark 3.5.6 processed 330,000 input rows. Repartitioning to four and nine partitions produced identical funnel totals of 100,000 views, 100,000 adds and 50,000 ordered payments. These are counts of qualifying sessions, not raw clicks.

[Hands-on tutorial — The one-minute gap that changes conversion](TUTORIAL.md)
