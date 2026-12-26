"""Latest Profile Per User

Difficulty: Medium
Topics: Data Cleaning, Window Functions
Companies: Razorpay, Spotify
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/dedupe-latest-profile-per-user-v2

Given `profile_updates(user_id, name, updated_at)`, keep only the row with the **largest `updated_at`** for each `user_id`. Return `user_id, name, updated_at` sorted by `user_id` asc.

## Sample input

| user_id | name | updated_at |
|---|---|---|
| 4 | Rohan | 1554 |
| 4 | Aanya | 5960 |
| 4 | Dev | 2033 |
| 1 | Aditi | 2788 |
| 4 | Meera | 9292 |
| 1 | Zara | 7151 |

Explanation: Use `row_number` over the key partition ordered by `ts` desc; keep `rn=1`.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def solve(spark, dfs):
    w = Window.partitionBy('user_id').orderBy(F.col('updated_at').desc())
    return (dfs['profile_updates'].withColumn('rn', F.row_number().over(w))
              .filter('rn = 1').select('user_id','name','updated_at').orderBy('user_id'))
