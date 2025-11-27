# TFT Lakehouse Project
## Overview
The goal of this project is to provide statistics and analytics about Teamfight Tactics matches.
The dashboard focuses on answering key questions related to win rate, pick frequency, and average placement for different in-game entities, including:
- Champions: Units that appear in a player’s board during a match.
- Items: Items equipped by champions.
- Traits: Trait synergies activated by players.
- Compositions: The combination of traits and champions used by a player.
- Companions (Little Legends): The little legend a player uses during the match (j4f).

The system aims to allow users to explore how various factors influence match outcomes and identify patterns across large match datasets.

## Data Pipeline Architecture
The end-to-end data pipeline includes the following steps:

- Extract raw match data from the Riot Games API and load it into the Data Lake (MinIO object storage). A Python ingestion script retrieves data from the API and stores the raw JSON files in raw folder.

- Transform raw data into curated datasets using the Medallion Architecture (Bronze → Silver → Gold). Apache Airflow orchestrates Spark jobs and submits them to the Spark cluster in client mode (the Airflow scheduler acts as the Spark client). The transformed Silver and Gold datasets are written back to MinIO using the Iceberg table format, with Nessie serving as the catalog.

- Build dashboards using Metabase: Trino acts as the query engine: the coordinator plans the query, and workers execute it on Iceberg tables stored in MinIO.
Metabase connects to Trino to visualize the curated data from the Gold layer.

![Data Pipeline Architecture](assets/architecture.png)

## Data Source
The data is extracted from the Riot API in three steps:

- Extract league entries using the [TFT-LEAGUE-V1](https://developer.riotgames.com/apis#tft-league-v1) API.

- For each entry, get the list of matches they played using the [TFT-MATCH-V1](https://developer.riotgames.com/apis#tft-match-v1) API.

- For each match, retrieve detailed match data using the [TFT-MATCH-V1](https://developer.riotgames.com/apis#tft-match-v1) API. Make sure each match is requested only once to avoid duplicates.

## Tech Stacks
### 1. MinIO Object Storage
MinIO is a high-performance, open-source, S3-compatible object storage system.
In this project, MinIO serves as the storage backend, storing both raw and transformed data (JSON, Parquet, Avro, ...).
It exposes S3 APIs that can be used by Airflow, Spark, Trino, Iceberg, and Nessie for data ingestion, processing, and query operations.
### 2. Iceberg (Table Format)
Apache Iceberg is a high-performance, open-source table format designed for large analytic datasets in data lakes.
It runs on top of storage systems such as Amazon S3, HDFS, and Google Cloud Storage, and brings database-like capabilities to data lakes.

Iceberg provides:
- Atomic metadata transactions (ACID)
- Schema evolution without rewriting data
- Hidden partitioning for efficient querying
- Snapshot-based isolation and time travel
- Reliable table layouts for high-performance engines like Spark, Flink, Trino, and Presto

In this project, Iceberg serves as the table layer, enabling the data lake to behave more like a structured, queryable database while still retaining the scalability and cost benefits of object storage.
### 3. Project Nessie
Project Nessie is a Git-like Transactional Catalog for Data Lakes.
Nessie manages versioned metadata pointers for tables (e.g., Apache Iceberg) and provides branching, tagging, commits, and time-travel for data.

With Nessie, you can:

- Create isolated branches for development, testing, or experimentation
- Commit changes to table metadata atomically
- Tag consistent snapshots for reproducibility
- Enable CI/CD workflows for data pipelines
- Integrate with engines such as Spark, Flink, Trino, Dremio, Iceberg
- Reproduce or roll back the entire data lake state at any point in time

Nessie improves governance, experiment isolation, and production safety for modern data lake architectures. In this project, Nessie serves as "the metadata brain" for Iceberg tables. 
### 4. Apache Airflow
Apache Airflow is an open-source platform for developing, scheduling, and monitoring batch-oriented workflows. It allows you to define workflows as code (DAGs), orchestrate data pipelines, manage dependencies, and ensure tasks run in the correct order. Airflow provides a powerful scheduler, a rich UI for monitoring pipeline status, and strong integration with modern data engineering tools.

In this project, airflow acts as a conductor, coordinating tasks from data collection, loading raw data into the data lake, and processing data in turn at the Bronze -> Silver -> Gold levels according to the Medallion architecture.
### 5. Apache Spark
Apache Spark is an open-source, unified analytics engine designed for large-scale data processing. It provides high-performance distributed computation with rich APIs for SQL, batch processing, streaming, and machine learning.
In this project, Spark serves as the core processing engine that transforms data across the Bronze → Silver → Gold layers (Medallion Architecture):
- Bronze Layer: Convert raw JSON data into Parquet format, while adding metadata columns (such as ingestion date, source system, ...). This layer standardizes raw data into an optimized structure.
- Silver Layer: Clean, normalize, and validate the Bronze data. Apply schema enforcement, type correction, deduplication, and join enrichment.
- Gold Layer: Transform Silver data into dimensional models, producing curated dimension tables (dim) and fact tables (fact) for analytics, reporting, and downstream business applications. Gold represents the final semantic layer, optimized for BI and metric computation.

In this project, Spark is responsible for processing data based on pre-written jobs, ensuring that data goes from raw to curated form.
### 6. Trino
Trino is an open-source, distributed SQL query engine designed for interactive analytics on large datasets.
It can query data across one or more heterogeneous data sources such as object storage (S3/GCS/HDFS), relational databases, NoSQL systems, or data lake table formats like Iceberg.

In this project, Trino acts as the query engine that exposes a unified SQL interface over the Iceberg tables stored in the data lake. It provides fast, ANSI SQL-compliant querying for downstream analytics tools.

### 7. Metabase
Metabase is an open-source business intelligence (BI) platform that enables users to explore data, create visualizations, build dashboards, and run queries without writing code.

In this project, Metabase connects to Trino as its SQL engine.
Trino handles all query execution on Iceberg tables, while Metabase provides the user-friendly UI for interactive analysis, reporting, and dashboarding.
## Project Structure
```
├── Makefile
├── README.md
├── airflow
│   ├── docker-compose-lightweight.yaml
│   ├── docker-compose.yaml
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config
│   │   └── airflow.cfg
│   └── dags
│       ├── extract_challenger.py
│       ├── extract_grandmaster.py
│       ├── extract_master.py
│       ├── transform_bronze.py
│       ├── transform_gold.py
│       ├── transform_silver.py
│       ├── spark-job
│       │   ├── utils.zip
│       │   ├── bronze
│       │   │   ├── bronze_assets.py
│       │   │   └── bronze_matches_info.py
│       │   ├── gold
│       │   │   ├── gold_dim_champion.py
│       │   │   ├── gold_dim_companion.py
│       │   │   ├── gold_dim_item.py
│       │   │   ├── gold_dim_match.py
│       │   │   ├── gold_dim_trait.py
│       │   │   ├── gold_fact_companions_players.py
│       │   │   ├── gold_fact_participants_matches.py
│       │   │   ├── gold_fact_traits_players.py
│       │   │   ├── gold_fact_units_items.py
│       │   │   └── gold_fact_units.py
│       │   ├── silver
│       │   │   ├── init_lakehouse.py
│       │   │   ├── silver_champions.py
│       │   │   ├── silver_companions.py
│       │   │   ├── silver_items.py
│       │   │   ├── silver.py
│       │   │   └── silver_traits.py
│       │   └── utils
│       │       ├── ddl.py
│       │       ├── __init__.py
│       │       ├── schema.py
│       │       └── spark_utils.py
│       └── utils
│           ├── airflow_utils.py
│           ├── common.py
│           ├── extract_data.py
│           └── __init__.py
├── minio
│   ├── docker-compose.yaml
│   └── init-bucket.sh
├── spark
│   ├── docker-compose.yaml
│   └── Dockerfile
└── trino
    ├── docker-compose.yaml
    ├── config
    │   ├── catalog
    │   │   └── iceberg.properties
    │   ├── coordinator
    │   │   ├── config.properties
    │   │   └── jvm.config
    │   └── worker
    │       ├── config.properties
    │       └── jvm.config
    └── sql
        ├── champions_stats.sql
        ├── companions_stats.sql
        ├── compositions_stats.sql
        ├── items_stats.sql
        └── traits_stats.sql
```
## Preresequite
- Docker and Docker Compose
- Make
## Setup
1. Clone this repository:
```
git clone https://github.com/truongvude/tft-lakehouse.git
cd tft-lakehouse
```
2. Rename .env_example to .env
```
mv airflow/.env_example airflow/.env
```
3. Run services:
```
make all
```
## Access services
1. MinIO UI: http://localhost:9001
2. Nessie UI: http://localhost:19120
3. Airflow webserver: http://localhost:8080
4. Spark Master UI: http://localhost:8081
5. Trino UI: http://localhost:8082
6. Metabase UI: http://localhost:3000
## Orchestration
The data pipeline is ostrestrated by Airflow. Make sure to create Airflow Variables, Connections and Pools before running the DAGs:

**1. Extract DAG:**
![extract_dag](assets/dag_1.png)

**2. Transform to bronze DAG:**
![raw_to_bronze_dag](assets/dag_2.png)

**3. Transform to silver DAG:**
![bronze_to_silver_dag](assets/dag_3.png)

**4. Transform to gold DAG:**
![silver_to_gold_dag](assets/dag_4.png)

## Query Execution
![Trino UI](assets/trino.png)
## Dashboard
![Dashboard 1](assets/dashboard_1.png)
![Dashboard 2](assets/dashboard_2.png)
