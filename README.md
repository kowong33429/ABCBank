docker-compose down -v
docker-compose up -d
docker logs -f abc_bank_db2
docker exec -it abc_bank_db2  ls -l /tmp 

py pipeline.py --run_date 2025-02-03
py spark_pipeline.py --run_date 2025-02-03
spark-submit spark_pipeline.py --run_date 2025-02-03

install 
pip install ibm_db_sa #DB2


# ABC Bank Data Engineering Pipeline

This repository contains an end-to-end data engineering pipeline for ABC Bank, designed to ingest, validate, enrich, and aggregate daily transaction data into a Business Intelligence Data Mart.

## 🚀 Quick Start (Local Environment)

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Apache Spark

### 1. Start IBM DB2 Database
```bash
docker-compose up -d
# Check logs until setup is complete
docker logs -f abc_bank_db2
```

### 2. Install Dependencies
```bash
pip install pandas numpy sqlalchemy ibm_db_sa ibm_db pyspark
```

### 3. Run Pipeline
You can run either the Pandas-based or PySpark-based pipeline for a specific date:
```bash
# Run Pandas Pipeline
python python/pipeline.py --run_date 2025-02-03

# Run PySpark Pipeline
spark-submit spark/spark_pipeline.py --run_date 2025-02-03
```

---

## ☁️ Cloud Solution Design (Microsoft Azure)

To scale this pipeline for enterprise production, **Microsoft Azure** is highly recommended. It is extremely beginner-friendly (thanks to visual low-code tools) and is a gold standard for banking and financial institutions regarding security and compliance.

### Component Mapping (Local ➡️ Azure)

| Component | Local On-Premise | Azure Managed Service | Why this service? |
| :--- | :--- | :--- | :--- |
| **Data Lake / Storage** | Local File System (CSV/Parquet) | **Azure Data Lake Storage Gen2 (ADLS Gen2)** | Highly scalable, hierarchical cloud storage perfect for Big Data and Parquet files. |
| **Orchestration** | Apache Airflow | **Azure Data Factory (ADF)** | Low-code/drag-and-drop orchestrator. Perfect for beginners and natively integrates with all Azure services without managing servers. |
| **Data Processing (ETL)** | Local PySpark / Pandas | **Azure Databricks** | Managed Apache Spark environment. Extremely powerful for transforming large-scale bank transactions. The existing PySpark code can be migrated here with minimal changes. |
| **Data Warehouse** | IBM DB2 | **Azure SQL Database** | Fully managed relational database. Easy to migrate DB2 schemas over, uses standard SQL, and requires zero server maintenance. |
| **Business Intelligence**| BI Dashboard | **Power BI** | Industry-leading BI tool that integrates seamlessly with Azure SQL Database. |

### Azure Architecture Diagram

Below is the proposed Cloud Architecture for the ABC Bank pipeline. You can view this diagram using any Markdown viewer or Draw.io.

```mermaid
graph TD
    classDef azure fill:#0078D4,color:white,stroke:#005BA1,stroke-width:2px;
    classDef powerbi fill:#F2C811,color:black,stroke:#B38F00,stroke-width:2px;
    classDef process fill:#dae8fc,stroke:#333,stroke-width:2px;
    classDef orchestrator fill:#e1d5e7,stroke:#333,stroke-width:2px,stroke-dasharray: 5 5;

    %% Data Sources
    subgraph OnPremise ["On-Premise / External Sources"]
        S1[("Core Banking System<br/>CSV Exports")]
    end

    %% Azure Cloud
    subgraph AzureCloud ["Microsoft Azure Cloud"]
        
        %% Storage
        subgraph StorageLayer ["Storage Layer"]
            ADLS[("Azure Data Lake Storage Gen2<br/>(Raw / Cleansed / Merged)")]:::azure
        end
        
        %% Compute
        subgraph ComputeLayer ["Compute & Transformation Layer"]
            ADB["Azure Databricks<br/>(PySpark ETL Scripts)"]:::azure
        end
        
        %% Serving
        subgraph ServingLayer ["Serving Layer (Data Warehouse)"]
            ASQL[("Azure SQL Database<br/>(channel_segment_mart & bi_view)")]:::azure
        end

        %% Orchestration
        ADF(("Azure Data Factory<br/>(Pipeline Orchestration)")):::orchestrator
    end

    %% BI
    subgraph BI ["Business Intelligence"]
        PBI["Power BI<br/>(Dashboards & Reports)"]:::powerbi
    end

    %% Data Flow
    S1 -- Upload Raw Data --> ADLS
    ADLS -- Read Raw Data --> ADB
    ADB -- Write Clean/Merged Parquet --> ADLS
    ADB -- JDBC Upsert Data Mart --> ASQL
    
    %% Orchestration Flow
    ADF -. Triggers & Monitors .-> ADB
    
    %% BI Flow
    ASQL -- DirectQuery / Import --> PBI
```