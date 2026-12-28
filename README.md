# MiniBank: Streaming Fraud Detection on Databricks

An end-to-end data engineering project that ingests banking data, refines it through a medallion architecture, flags suspicious transactions and presents the results on a dashboard.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Confluent%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)

## Architecture

![Architecture](/Workspace/Users/abhirajshri99@gmail.com/MiniBank_Streaming/spark_stream_project/Architecture/Architecture.png)

## Data sources

| Data | Source | Ingestion method |
|---|---|---|
| Transactions | Kafka topic on Confluent Cloud | Structured Streaming Kafka connector |
| Fraud watchlist | Files | Auto Loader (incremental) |
| Customers | Neon (serverless PostgreSQL) | Lakeflow Connect |

## Medallion layers

**Bronze:** raw data as ingested from the three sources.

**Silver:** cleaned and refined with Spark Declarative Pipelines, with data quality checks.

**Gold:** business-ready datasets:
- **Fraud alerts:** a stream-static join of transactions with customers flags amounts above each customer's limit.
- **Running transaction counts:** streaming metrics for the dashboard.
- **Stream-stream joins:** combine streaming datasets for fraud detection.
- **Email notifications:** sent for fraud alerts.

## Pipeline

![Pipeline](/Workspace/Users/abhirajshri99@gmail.com/MiniBank_Streaming/spark_stream_project/images/Pipeline_Orchestration.png)

## Dashboard

A Databricks AI/BI dashboard, built with the help of Genie.

![Monitoring Dashboard](/Workspace/Users/abhirajshri99@gmail.com/MiniBank_Streaming/spark_stream_project/images/Monitoring Dashboard.png)

## Orchestration

The pipeline runs on a schedule in Databricks.

## Tech stack

Databricks, PySpark, Spark Declarative Pipelines, Delta Lake, Confluent Kafka, Auto Loader, Lakeflow Connect, Neon PostgreSQL, AI/BI Dashboards and Genie.

## Setup

1. Clone this repository into a Databricks Git folder.
2. Store your Kafka credentials in a Databricks secret scope. Never hardcode them.
3. Create the Neon connection for Lakeflow Connect.
4. Create the Spark Declarative Pipeline using the source files in this repository.
5. Run the pipeline, then schedule it.
