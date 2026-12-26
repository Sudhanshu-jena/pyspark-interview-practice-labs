"""Month-over-Month Retention

Difficulty: Hard
Topics: Joins, Aggregation
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/month-over-month-retention

The `orders` table records which customers ordered in each month.

For every month after the first, count customers who also ordered in the immediately preceding month. Return `month, retained_customers` where `month` is the later month. Sort by `month` ascending.

Explanation: Self-join orders on customer, keep rows where the later month equals the earlier month plus one, then count distinct customers per later month.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def solve(spark, dfs):
    current = dfs['orders'].select('customer_id', F.col('order_month').alias('month'))
    previous = dfs['orders'].select('customer_id', F.col('order_month').alias('prev_month'))
    return (current.join(previous, 'customer_id')
            .filter(F.col('month') == F.col('prev_month') + 1)
            .groupBy('month')
            .agg(F.countDistinct('customer_id').alias('retained_customers'))
            .orderBy('month'))
