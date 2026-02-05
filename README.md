📈 Stock Market Data Pipeline
End-to-End Data Engineering Project

This project implements a fully automated end-to-end data pipeline for ingesting, processing, and storing stock market data (NVIDIA – NVDA), following modern Data Engineering best practices.

The architecture is designed to be scalable, reproducible, and production-oriented, integrating orchestration, distributed processing, a Data Lake layer, and a Data Warehouse.

🧠 What this project demonstrates

Real-world ETL pipeline design (not standalone scripts)

Workflow orchestration with task dependencies

Distributed data processing using Spark

Docker-based, reproducible infrastructure

Data observability with monitoring and alerting

Clear separation between raw and processed data layers

🛠️ Tech Stack

Orchestration: Apache Airflow (Astro SDK)

Infrastructure: Docker & Docker Compose

Processing: Apache Spark (PySpark)

Data Lake: MinIO (S3-compatible storage)

Data Warehouse: PostgreSQL

Monitoring & Alerts: Slack API

🔄 Pipeline Architecture (ETL Flow)

Sensor
Airflow continuously monitors the availability of data from the Yahoo Finance API.

Extract
Historical stock market data is retrieved in JSON format.

Load (Raw Zone)
Raw data is stored in a MinIO bucket, simulating an S3-based Data Lake.

Transform
A Spark job running in a dedicated Docker container cleans, normalizes, and transforms the raw JSON data into a structured CSV format.

Load (Analytics Zone)
The transformed data is automatically ingested into PostgreSQL for analytical use.

Alerting
Slack notifications report the success or failure of each pipeline execution.

✨ Key Features

Fully dockerized infrastructure

Decoupled orchestration and processing layers

S3-compatible Data Lake implementation

Scalable Spark-based transformations

Real-time pipeline monitoring with Slack alerts

Designed to simulate a production-ready data workflow

🎯 Use Case

This project simulates a real-world financial data pipeline, demonstrating how market data can be ingested from external APIs, processed at scale, and stored in an analytics-ready format.

📌 Future Improvements

Support for multiple stock tickers

Data quality checks and validations

Incremental loads and partitioning

Integration with BI or visualization tools
