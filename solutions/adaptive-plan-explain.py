"""Optimization: Inspect Physical Plan & Broadcast Join

Difficulty: Medium
Topics: Optimization, AQE, Explain, Broadcast
Companies: Google, Amazon, Databricks
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/adaptive-plan-explain

Senior Spark interviews always ask how you prove whether Catalyst chose a `BroadcastHashJoin` or fell back to `SortMergeJoin`.

1. Filter `dfs['orders']` to valid positive rows (`amount > 0`).
2. Join to `F.broadcast(dfs['regions'])` on `'region_id'`.
3. Inspect the query plan using `.explain()` so `BroadcastHashJoin` is verified.
4. Return `order_id, region_name, amount` sorted by `order_id`.

Explanation: Calling `.explain()` confirms Catalyst swapped out a shuffle-heavy `SortMergeJoin` for an in-memory `BroadcastHashJoin` alongside Adaptive Query Execution (`AdaptiveSparkPlan`).
"""

from pyspark.sql import functions as F

def solve(spark, dfs):
    valid = dfs['orders'].filter(F.col('amount') > 0)
    joined = valid.join(F.broadcast(dfs['regions']), on='region_id', how='inner')
    joined.explain()
    return joined.select('order_id', 'region_name', 'amount').orderBy('order_id')
