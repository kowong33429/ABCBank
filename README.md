# ABC Bank Data Engineering Pipeline

A complete data pipeline for ABC Bank. This project collects daily transaction data, cleans it up, and summarizes the results into a Data Mart. The goal is to provide high-quality, reliable data that is instantly ready for BI dashboards and analytics.

## Docker Environment Setup

This project uses `docker-compose` to spin up the required local infrastructure. 
```bash
Running `docker-compose up -d` 
```
will start two main containers:
- **`abc_bank_db2`**: An IBM DB2 database instance serving as the local Data Warehouse. Port `50000` is exposed to allow external connections (e.g., from local PySpark or BI tools).
- **`abc_bank_airflow`**: An Apache Airflow container used for orchestrating the daily data pipelines. Local directories (`./python`, `./data`, `./output`, `./db2`, `./airflow/dags`) are mounted as volumes so that code modifications on your host machine are instantly reflected inside the container.

To shut down the environment and clear the database storage completely:
```bash
docker-compose down -v
```

## Quick Start (Local Environment)

### 1. Start IBM DB2 Database & Apache Airflow
Ensure Docker and Docker Compose are installed.
```bash
docker-compose up -d
docker logs -f abc_bank_db2 # Follow DB2 logs to verify if the container is ready
```

### 2. Install Dependencies
```bash
pip install pandas numpy sqlalchemy ibm_db_sa ibm_db pyspark
```

### 3. Run Pipeline
You can execute either the Pandas or PySpark pipeline locally for a specific date:
```bash
# Run Pandas Pipeline
py python/pipeline.py --run_date 2025-02-03

# Run PySpark Pipeline
py spark_pipeline.py --run_date 2025-02-03
```

## Pipeline & Design Decisions

The pipeline serves as a lightweight alternative for local development and processing smaller datasets. It leverages standard Python libraries (Pandas) without requiring a Java/Hadoop ecosystem setup.

### Pipeline Processing Steps
Both the Pandas and PySpark pipelines share the exact same step-by-step logic. Here is a high-level summary of the data flow:

- **1. Extract**: Reads raw transaction data from CSV files and filters it by the provided `--run_date`.
- **2. Data Quality & Rejection**: Applies business rules to drop invalid records (e.g., negative amounts, missing IDs, invalid transaction types/statuses). Rejected records are saved separately to a `rejected_YYYY-MM-DD.csv` file for auditing.
- **3. Transform & Merge**: Cleans up string formats, removes exact duplicate records, and enriches the transactions by joining them with Account, Customer, and Branch dimensions.
- **4. Feature Engineering**: Derives new columns required for reporting, such as `is_high_value`, `is_weekend`, `hour_bucket`, and calculates an accurate, chronological `running_balance` for each account.
- **5. Data Mart Aggregation**: Groups the enriched data by `channel` and `segment` to aggregate daily metrics (total amount, averages, transaction counts, max/min values).
- **6. Load (Idempotent Upsert)**: Saves the aggregated Data Mart into a highly-compressed `.parquet` file. Finally, it connects to the DB2 database, deletes any existing records for that `run_date` to prevent duplication, and inserts the new data.

### Design Decisions
- **In-Memory Processing**: Uses Pandas DataFrames for quick, in-memory data manipulations such as filtering, merges, and grouped aggregations.
- **Running Balance Calculation**: Computes the running balance efficiently for single-node execution using Pandas `groupby` and `cumsum()`, which is straightforward and effective for datasets that fit within the machine's memory.
- **SQLAlchemy DB Upsert**: Connects to the DB2 database using `sqlalchemy` and `ibm_db_sa`. Similar to the PySpark pipeline, it performs an idempotent upsert by executing a `DELETE` query for the `run_date` before calling Pandas' `to_sql()` to append the new records.

## PySpark Pipeline & Design Decisions

### Partition Strategy
The PySpark pipeline saves the cleansed and aggregated Data Mart into Parquet format, partitioned by `run_date` (e.g., `/output/run_date=2025-02-03/`).
- **Why Partition by `run_date`?**: Daily batch processing naturally aligns with date-based partitioning. It optimizes query performance for downstream analytics (BI tools can prune partitions to read only relevant dates without scanning the entire dataset) and simplifies operations like backfilling or deleting a specific day's data.

### Design Decisions
- **Early Rejection**: Invalid transactions (e.g., negative amounts, missing foreign keys, invalid statuses) are filtered out immediately and saved to a separate `rejected_YYYY-MM-DD.csv` file. This ensures downstream calculations are accurate while preserving a complete audit trail of data quality issues.
- **Idempotency**: The pipeline safely deletes existing records for the target `run_date` in the DB2 database before upserting the new data. This prevents duplicate data in the Data Mart if a pipeline is rerun for the same date.
- **Window Functions for Running Balance**: To calculate the running balance efficiently and accurately across millions of rows, PySpark's `Window` functions are utilized, partitioning by `account_id` and ordering by transaction time.

### DB Upsert & Optimization
- **Idempotent Upsert (Delete-then-Insert)**: Instead of using complex SQL `MERGE` statements, the pipeline achieves idempotency by executing a `DELETE FROM ... WHERE run_date = 'YYYY-MM-DD'` prior to data insertion. This ensures that rerunning a pipeline for a specific date will never result in duplicate records, while maintaining predictable database performance.
- **JDBC Batch Insertion**: For PySpark, the database write operation is optimized by using the Spark JDBC writer (`df.write.jdbc(..., mode="append")`). Spark automatically handles batching the insert statements, which is significantly faster than inserting rows one by one.
- **Connection Tuning (Future Proofing)**: When scaling to larger datasets, properties such as `batchsize` and `numPartitions` can be configured directly in the Spark JDBC writer to parallelize database writes across multiple Spark executors, preventing bottlenecks at the database layer.

## Cloud Solution Design

To scale this pipeline for enterprise production, **Microsoft Azure** is the chosen cloud provider due to its robust security, financial compliance standards, and seamless integration of data services.

### Component Mapping (Local -> Azure Managed Services)

| Local / On-Premise Component | Azure Managed Service | Justification |
| :--- | :--- | :--- |
| **Data Storage** (Local CSV/Parquet) | **Azure Data Lake Storage Gen2 (ADLS Gen2)** | Highly scalable, hierarchical cloud storage optimized for Big Data analytics and Parquet files. |
| **Orchestration** (Apache Airflow) | **Azure Data Factory (ADF)** | Provides enterprise-grade orchestration with low-code visual tools and native integration with the Azure ecosystem without server maintenance. |
| **Data Processing** (Pandas, PySpark) | **Azure Databricks** | Migrating to Azure Databricks provides a fully managed platform that eliminates local hardware constraints. The existing PySpark and Pandas code can be seamlessly migrated here to process banking transactions at scale using distributed cloud computing.  |
| **Data Warehouse** (IBM DB2) | **Azure SQL Database** | Fully managed relational database. Offers high availability, automated backups, and seamless integration with downstream reporting tools. |
