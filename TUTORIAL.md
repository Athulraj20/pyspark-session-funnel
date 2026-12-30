# The one-minute gap that changes conversion

Two shoppers each view a product, add it and pay. Only one completes the funnel within a session.

## Predict the result

Use minutes 0, 5 and 35 for the first visitor. For the second, change only the payment to minute 36. Then shuffle the rows and replay the add event.

## Run a small counterexample

From the repository root run `python tutorial_check.py` with Python 3 and assertions enabled. This is a local logic check using synthetic records. It does not execute the platform engine.

The first visitor has a 30-minute gap after the add. The second has 31 minutes, starting a new session. Under a strict greater-than-30 rule the first converts and the second does not. Payment presence alone counts both.

## Compare with the project

[funnel.py](funnel.py) orders events by minute and sequence within each visitor. Compare that ordering with the sorted tuples below. The small example models one visitor at a time and removes exact duplicates.

## Extend the exercise

Try a payment before the add at the same minute. Verify that the sequence field resolves the tie. Without a trusted sequence, record the ambiguity rather than inventing an event order.

[Analyticliya project walkthrough](https://analyticliya.in/projects/pyspark-session-funnel) · [Project setup](README.md)
