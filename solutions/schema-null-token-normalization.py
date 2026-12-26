"""Normalise Null Tokens

Difficulty: Medium
Topics: Data Quality, Nulls, Cleaning, CSV
Companies: Spotify, Netflix
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/schema-null-token-normalization

A review export writes missing scores as `NULL`, `N/A`, `-` or an empty field - in any letter case. Treat all four as missing.

Return `review_id, score, quality` sorted by `review_id`:

- `score` is an `int`, or `null` when the raw token is missing
- `quality` is `'missing'` for those rows and `'complete'` otherwise

Normalise with `upper(trim(...))` before comparing, so `n/a` and `N/A` behave the same.

Explanation: `upper(trim(col))` collapses the spelling differences. The `when` expression then produces both the cleaned value and an audit flag from the same condition.
"""

from pyspark.sql import functions as F

MISSING_TOKENS = ['NULL', 'N/A', '-', '']

def solve(spark, dfs, paths):
    reviews = spark.read.option('header', True).csv(paths['reviews'])
    token = F.upper(F.trim(F.col('score')))
    is_missing = token.isNull() | token.isin(MISSING_TOKENS)
    return (reviews
            .select(
                F.col('review_id').cast('int').alias('review_id'),
                F.when(is_missing, F.lit(None))
                 .otherwise(F.col('score').cast('int'))
                 .alias('score'),
                F.when(is_missing, F.lit('missing'))
                 .otherwise(F.lit('complete'))
                 .alias('quality'),
            )
            .orderBy('review_id'))
