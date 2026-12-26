"""Second-Highest Salary per Department

Difficulty: Hard
Topics: Window Functions, Ranking
Run & auto-grade free in browser (no Docker): https://dataarena.dev/pyspark/problems/second-highest-salary-per-department

The `employees` table contains salaries by department.

Return `department, employee_id, salary` for the second-highest distinct salary in each department. If multiple employees share that salary, return all of them. Sort by `department`, then `salary` descending, then `employee_id` ascending.

Explanation: Use `dense_rank()` partitioned by department and ordered by salary descending, then keep rank 2.
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def solve(spark, dfs):
    w = Window.partitionBy('department').orderBy(F.col('salary').desc())
    return (dfs['employees']
            .withColumn('rn', F.dense_rank().over(w))
            .filter(F.col('rn') == 2)
            .select('department', 'employee_id', 'salary')
            .orderBy('department', F.col('salary').desc(), 'employee_id'))
