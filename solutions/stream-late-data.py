"""Streaming: Watermark & Late-Event Deduplication

Difficulty: Hard
Topics: Streaming, Watermark, Deduplication, Late Data
Companies: Uber, Stripe, Databricks
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/stream-late-data

Given `dfs['events']` (`event_id, event_ts, amount`), protect downstream state from late retries and unbounded memory growth:

1. Call `.withWatermark('event_ts', '15 minutes')`.
2. Drop late events arriving before the active watermark cutoff (`event_ts >= '2026-05-01 11:45:00'`).
3. Deduplicate identical events with `.dropDuplicates(['event_id'])`.
4. Return `event_id, event_ts, amount` ordered by `event_id`.

Explanation: Combining `.withWatermark('event_ts', '15 minutes')` with `dropDuplicates(['event_id'])` lets Spark prune seen event keys older than the watermark while discarding stale retries cleanly.
"""

from pyspark.sql import functions as F

def solve(spark, dfs):
    return (
        dfs['events']
        .withWatermark('event_ts', '15 minutes')
        .filter(F.col('event_ts') >= '2026-05-01 11:45:00')
        .dropDuplicates(['event_id'])
        .select('event_id', 'event_ts', 'amount')
        .orderBy('event_id')
    )
