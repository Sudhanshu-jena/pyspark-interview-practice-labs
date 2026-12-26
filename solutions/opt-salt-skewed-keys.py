"""Optimization: Salt Skewed Join Keys

Difficulty: Hard
Topics: Optimization, Skew, Salting
Companies: Amazon, Walmart
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/opt-salt-skewed-keys

One `product_id` dominates `sales` (skew). Salt the join key by appending a
bucket number so the hot key is spread across partitions. Join salted sales to
salted products and return `sale_id, product_name, amount` sorted by
`sale_id`. Use 3 salt buckets (0, 1, 2).

Explanation: Salting replicates each row across buckets and joins on the salted key, spreading the hot key across partitions.
"""

from pyspark.sql import functions as F

def solve(spark, dfs):
    sales = dfs['sales']
    products = dfs['products']
    salt_buckets = spark.createDataFrame([(0,), (1,), (2,)], ['salt'])
    sales_s = (sales
               .crossJoin(salt_buckets)
               .withColumn('salt_key', F.concat(F.col('product_id').cast('string'), F.lit('_'), F.col('salt').cast('string'))))
    products_s = (products
                  .crossJoin(salt_buckets)
                  .withColumn('salt_key', F.concat(F.col('product_id').cast('string'), F.lit('_'), F.col('salt').cast('string'))))
    return (sales_s
            .join(products_s, on='salt_key', how='inner')
            .select('sale_id', 'product_name', 'amount')
            .dropDuplicates(['sale_id', 'product_name', 'amount'])
            .orderBy('sale_id'))
