"""Cohort Retention

Difficulty: Hard
Topics: Window Functions, Aggregation
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/cohort-retention

The `orders` table records a customer and the month of each order.

Assign each customer to their first order month (the cohort). For each cohort and each month number starting at 0, count the distinct customers who ordered. Return `cohort_month, month_number, customers`, sorted by `cohort_month`, then `month_number` ascending.

Explanation: Find each customer's minimum order month, join it back, subtract to get the month number, then group and count distinct customers.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def solve(spark, dfs):
    first = dfs['orders'].groupBy('customer_id').agg(F.min('order_month').alias('cohort_month'))
    return (dfs['orders']
            .join(first, 'customer_id')
            .withColumn('month_number', F.col('order_month') - F.col('cohort_month'))
            .groupBy('cohort_month', 'month_number')
            .agg(F.countDistinct('customer_id').alias('customers'))
            .orderBy('cohort_month', 'month_number'))
