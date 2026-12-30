# What happens when a late event joins two sessions?

An initial view at minute 0 and a payment at minute 50 belong to different sessions under a 30-minute inactivity rule. An add-to-cart event later arrives with an event time of minute 25. Recomputing by event time now produces a single session.

## Reproduce locally

Copy this block into a Python 3.10+ shell or run it as a script. It uses synthetic data and the standard library. Keep assertions enabled.

```python
def sessions(events):
    result = []
    previous = None
    for minute, sequence, action in sorted(events):
        if previous is None or minute - previous > 30:
            result.append([])
        result[-1].append(action)
        previous = minute
    return result

early = [(0, 1, "view"), (50, 3, "pay")]
late = (25, 2, "add")
assert sessions(early) == [["view"], ["pay"]]
assert sessions([late, *early]) == [["view", "add", "pay"]]
assert len(sessions([(0, 1, "view"), (30, 2, "add")])) == 1
assert len(sessions([(0, 1, "view"), (31, 2, "add")])) == 2
print("One late event merged two sessions")
```

## Interpret the result

This single-user batch reference assumes unique event sequences. When moving to PySpark, partition by user and order by event time and sequence. Rebuild the affected neighborhood, including both adjacent sessions. Appending a new session without removing the old results double-counts the shopper.

Use this as a portfolio exercise when [comparing Fabric and Databricks tracks](https://analyticliya.in/guides/compare-certifications). Explain how your implementation handles events beyond the correction window.

Published by Analyticliya as a companion to [the original lab](TUTORIAL.md).
