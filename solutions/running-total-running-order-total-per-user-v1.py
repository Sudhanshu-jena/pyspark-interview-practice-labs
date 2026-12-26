"""Running Order Total Per User

Difficulty: Medium
Topics: Window Functions, Aggregations
Companies: Salesforce, Snowflake
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/running-total-running-order-total-per-user-v1

Given `orders(order_id, user_id, amount)`, compute a **cumulative sum** of `amount` per `user_id` ordered by `order_id`. Return `user_id, order_id, amount, running_total` sorted by `user_id` asc, `order_id` asc. Round to 2 decimals.

## Sample input

| order_id | user_id | amount |
|---|---|---|
| 1 | 3 | 64.57 |
| 2 | 3 | 25.61 |
| 3 | 3 | 96.67 |
| 4 | 1 | 37.55 |
| 5 | 2 | 65.22 |
| 6 | 1 | 82.34 |

Explanation: Window with `rowsBetween(unboundedPreceding, currentRow)` gives a cumulative sum.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def solve(spark, dfs):
    w = Window.partitionBy('user_id').orderBy('order_id').rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (dfs['orders']
              .withColumn('running_total', F.round(F.sum('amount').over(w), 2))
              .select('user_id','order_id','amount','running_total')
              .orderBy('user_id','order_id'))
