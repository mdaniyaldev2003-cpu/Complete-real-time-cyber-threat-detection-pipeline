# 🛡️ Real-Time Cyber Threat Detection Pipeline

An end-to-end data engineering project that ingests live web server logs, detects cyber attacks in real time, stores the data in a MySQL database and AWS S3 data lake, orchestrates batch processing with Apache Airflow, queries data using Amazon Athena, and visualizes threats through a live Flask dashboard.

![Architecture](screenshots/architecture.png)

---

## 🎯 Overview

- **Real-time streaming** via Apache Kafka
- **Threat detection** (SQL Injection, XSS, Directory Traversal, Brute Force) using Python
- **Structured storage** in MySQL (relational) and **data lake** on AWS S3 (partitioned by date/hour)
- **Batch processing & orchestration** with Apache Airflow (hourly aggregations, data quality checks)
- **Serverless SQL analytics** with Amazon Athena
- **Live monitoring dashboard** built with Flask and Chart.js

---

## 🧰 Tech Stack

| Category          | Technology                                      |
|-------------------|-------------------------------------------------|
| Streaming         | Apache Kafka, Python (confluent-kafka)          |
| Detection Engine  | Python (regex + sliding window)                 |
| Databases         | MySQL (alerts & logs), AWS RDS (optional)       |
| Data Lake         | Amazon S3 (JSON, partitioned)                   |
| Query Engine      | Amazon Athena (SQL over S3)                     |
| Orchestration     | Apache Airflow (Docker)                         |
| Dashboard         | Flask, Bootstrap 5, Chart.js                    |
| Cloud             | AWS (S3, Athena, IAM)                           |
| Containerization  | Docker, Docker Compose                          |

---

## 🧩 Features

- ✅ Ingests synthetic web logs (70% normal, 30% attack)
- ✅ Detects **SQL Injection**, **XSS**, **Directory Traversal**, and **Brute Force** attacks
- ✅ Stores every log in MySQL (with attack flag) and uploads raw JSON to S3
- ✅ Airflow DAG runs hourly: attack summary, data quality checks
- ✅ Athena external table allows SQL queries directly on S3 data
- ✅ Live dashboard showing:
  - Attack summary cards (total attacks, unique IPs, top attack)
  - Time-series line chart (attacks per minute)
  - Auto-refreshing alerts table (last 20 alerts)
- ✅ Fully containerized (Kafka, Zookeeper, Airflow) with Docker Compose

---

## 🏗️ Architecture

![Architecture Diagram](screenshots/architecture.png)

*(You can create this diagram using [draw.io](https://draw.io) and export as PNG.)*

**Data Flow:**
1. Log Generator (Python) → Kafka topic `raw-weblogs`
2. Kafka Consumer (Python) → parse logs, detect threats
3. Insert into MySQL (`weblogs` & `alerts` tables)
4. Simultaneously upload JSON to S3 (`weblogs/year=.../month=.../day=.../`)
5. Airflow DAG aggregates hourly stats from MySQL & checks data quality
6. Athena external table queries S3 data for analytics
7. Flask dashboard reads MySQL and displays live alerts & charts

---

## 🚀 Getting Started

### Prerequisites
- Windows / macOS / Linux
- Docker Desktop
- Python 3.9+
- MySQL (local installation or Docker container)
- AWS account (free tier) with S3 and Athena access

### 1. Clone the Repository
```bash
git clone https://github.com/mdaniyaldev2003-cpu/Complete-real-time-cyber-threat-detection-pipeline.git
cd Complete-real-time-cyber-threat-detection-pipeline