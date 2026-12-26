# PySpark Interview Practice Labs (Free Browser Sandbox)

10 high-signal **PySpark & Spark SQL interview problems** covering skew salting, Adaptive Query Execution (AQE), broadcast joins, streaming watermarks, window functions, cohort retention, and null normalization.

Every problem below can be **edited, executed, and auto-graded free inside your browser** via Pyodide WebAssembly on **[DataArena](https://dataarena.dev/pyspark/problems)** — no Docker, no Java setup, no Databricks cluster, and no login required.

## 10 Flagship Problems & Reference Solutions

| # | Problem | Difficulty | Topics | Companies | Solution | Interactive Lab |
| :-: | --- | :-: | --- | --- | --- | --- |
| 1 | **Optimization: Salt Skewed Join Keys** | Hard | Optimization, Skew, Salting | Amazon, Walmart | [`opt-salt-skewed-keys.py`](./solutions/opt-salt-skewed-keys.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/opt-salt-skewed-keys) |
| 2 | **Optimization: Inspect Physical Plan & Broadcast Join** | Medium | Optimization, AQE, Explain | Google, Amazon, Databricks | [`adaptive-plan-explain.py`](./solutions/adaptive-plan-explain.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/adaptive-plan-explain) |
| 3 | **Join Optimization: Broadcast the Small Dimension** | Medium | Joins, Optimization, Broadcast | Uber, Airbnb | [`join-broadcast-small-dim.py`](./solutions/join-broadcast-small-dim.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/join-broadcast-small-dim) |
| 4 | **Streaming: Watermark & Late-Event Deduplication** | Hard | Streaming, Watermark, Deduplication | Uber, Stripe, Databricks | [`stream-late-data.py`](./solutions/stream-late-data.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/stream-late-data) |
| 5 | **Latest Profile Per User** | Medium | Data Cleaning, Window Functions | Razorpay, Spotify | [`dedupe-latest-profile-per-user-v2.py`](./solutions/dedupe-latest-profile-per-user-v2.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/dedupe-latest-profile-per-user-v2) |
| 6 | **Second-Highest Salary per Department** | Hard | Window Functions, Ranking | — | [`second-highest-salary-per-department.py`](./solutions/second-highest-salary-per-department.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/second-highest-salary-per-department) |
| 7 | **Running Order Total Per User** | Medium | Window Functions, Aggregations | Salesforce, Snowflake | [`running-total-running-order-total-per-user-v1.py`](./solutions/running-total-running-order-total-per-user-v1.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/running-total-running-order-total-per-user-v1) |
| 8 | **Cohort Retention** | Hard | Window Functions, Aggregation | — | [`cohort-retention.py`](./solutions/cohort-retention.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/cohort-retention) |
| 9 | **Month-over-Month Retention** | Hard | Joins, Aggregation | — | [`month-over-month-retention.py`](./solutions/month-over-month-retention.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/month-over-month-retention) |
| 10 | **Normalise Null Tokens** | Medium | Data Quality, Nulls, Cleaning | Spotify, Netflix | [`schema-null-token-normalization.py`](./solutions/schema-null-token-normalization.py) | [Run in Browser →](https://dataarena.dev/pyspark/problems/schema-null-token-normalization) |

## More Free Data & AI Engineering Guides on DataArena

- **[PySpark & Lakehouse Optimization Bible (16 Guides)](https://dataarena.dev/pyspark/learn/optimizations)** — AQE tuning, two-phase key salting, broadcast thresholds, Liquid Clustering, Snowflake micro-partitions & SARGable SQL.
- **[PySpark & Cloud Error Encyclopedia (18 Runbooks)](https://dataarena.dev/pyspark/learn/errors)** — Exit Code 137 (SIGKILL), Driver vs Executor OOM, BroadcastTimeout (300s), Delta `ConcurrentAppendException`, and Airflow zombies.
- **[All 243 PySpark & Spark SQL Problems](https://dataarena.dev/pyspark/problems)** — Multi-table retail, fintech KYC, and telemetry challenges with automated assertions.
- **[In-Browser DuckDB SQL Playground](https://dataarena.dev/pyspark/playground/duckdb)** & **[dbt Lineage Lab](https://dataarena.dev/pyspark/playground/dbt-lab)** — Run local SQL on CSV/JSON/Parquet with zero cloud uploads.
- **[6-Month AI Engineer Roadmap (24 Weeks, 6 Capstones)](https://dataarena.dev/ai/roadmap)** — Hybrid RAG, eval gates, FastMCP JSON-RPC 2.0, Prompt Lab & vLLM.

## Video Walkthroughs

- **YouTube (`@SudhanshuDataDev`):** [youtube.com/@SudhanshuDataDev](https://www.youtube.com/@SudhanshuDataDev) — Short visual breakdowns for PySpark optimization, production debugging, and AI systems.

## Running Solutions Locally

Each file in [`solutions/`](./solutions) defines `solve(spark, dfs)` using standard PySpark (`pyspark.sql.functions`). Pass a `SparkSession` and a dictionary of input DataFrames matching the schema shown on the linked DataArena problem page — or click **Run in Browser →** to execute and validate against sample and hidden tests immediately.

```bash
pip install pyspark
```

## License

Released under the [MIT License](./LICENSE).
