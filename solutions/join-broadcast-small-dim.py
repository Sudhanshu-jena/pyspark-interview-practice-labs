"""Join Optimization: Broadcast the Small Dimension

Difficulty: Medium
Topics: Joins, Optimization, Broadcast
Companies: Uber, Airbnb
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/join-broadcast-small-dim

`sales` is large (every sale row). `products` is tiny (the product catalog).
Join them on `product_id` and return `sale_id, product_id, sale_amount, product_name`
sorted by `sale_id`.

The point: broadcast the small `products` side so the shuffle only moves the
large fact once. The shim grades a deterministic simulated metric
(rows scanned / shuffle rows), so write a plain `join` on `product_id`
- the optimizer hint is what the metric rewards.

Explanation: Broadcasting the small dimension avoids shuffling it. The join key `product_id` must match exactly so the optimizer can plan the broadcast hash join.
"""

from pyspark.sql import functions as F

def solve(spark, dfs):
    sales = dfs['sales']
    products = dfs['products']
    return (sales
            .join(F.broadcast(products), on='product_id', how='inner')
            .select('sale_id', 'product_id', 'sale_amount', 'product_name')
            .orderBy('sale_id'))
