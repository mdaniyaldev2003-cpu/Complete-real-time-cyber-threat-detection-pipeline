# Real-Time Cyber Threat Detection Pipeline

An end-to-end data engineering project that streams simulated web-server logs through Apache Kafka, detects common web attacks in real time, stores everything in MySQL, runs hourly aggregation and data-quality checks with Apache Airflow, and shows live threats on a Flask dashboard.

## Overview

- **Streaming ingestion** with Apache Kafka (producer and consumer built on `confluent-kafka`)
- **Rule-based threat detection** in Python: SQL injection, XSS, directory traversal and brute-force login attempts
- **Relational storage** in MySQL (`weblogs`, `alerts` and `hourly_attack_summary` tables)
- **Orchestration** with Apache Airflow: an hourly attack summary and a data-quality check
- **Live dashboard** built with Flask and Chart.js: summary cards, an attacks-per-minute chart and a latest-alerts table
- **Containerized infrastructure** (Kafka, Zookeeper, Airflow, Postgres) with Docker Compose

## Architecture

```mermaid
flowchart LR
    A[Log generator<br/>producer.py] -->|raw-weblogs topic| B[(Apache Kafka)]
    B --> C[Consumer<br/>consumer.py<br/>threat detection]
    C --> D[(MySQL<br/>threat_db)]
    D --> E[Airflow DAG<br/>hourly summary and<br/>data-quality check]
    E --> D
    D --> F[Flask dashboard]
```

**Data flow**

1. `producer.py` generates synthetic web-server logs and publishes them to the Kafka topic `raw-weblogs`.
2. `consumer.py` reads each message, applies the detection rules and writes the log to `weblogs` (and to `alerts` when an attack is found).
3. The Airflow DAG `cyber_threat_aggregation` runs hourly. It stores per-attack-type counts in `hourly_attack_summary` and warns if no logs arrived recently.
4. The Flask dashboard reads MySQL and refreshes the summary cards, chart and alerts table automatically.

## Tech Stack

| Category         | Technology                                                   |
|------------------|--------------------------------------------------------------|
| Streaming        | Apache Kafka, Zookeeper, confluent-kafka (Python)            |
| Detection engine | Python (regex rules and a sliding window)                    |
| Storage          | MySQL                                                        |
| Orchestration    | Apache Airflow 2.7 (LocalExecutor, Postgres metadata DB)     |
| Dashboard        | Flask, Bootstrap 5, Chart.js                                 |
| Infrastructure   | Docker, Docker Compose                                       |

## Detection Rules

| Attack              | Rule                                                                                               |
|---------------------|----------------------------------------------------------------------------------------------------|
| SQL injection       | Endpoint matches patterns such as `UNION SELECT`, `SELECT ... FROM`, `' OR '1'='1`, `--`, `information_schema` |
| XSS                 | Endpoint contains `<script>`, `onerror=`, `onload=` or `alert(...)`                                |
| Directory traversal | Endpoint contains `../` or `..\`                                                                   |
| Brute force         | 5 or more failed logins (HTTP 401/403 on a login endpoint) from the same IP within 60 seconds      |

## Data Model

- `weblogs`: every processed request (`ip`, `ts`, `method`, `endpoint`, `status`, `size`, `user_agent`, `is_attack`, `attack_type`, `processed_at`)
- `alerts`: one row per detected attack (`ip`, `ts`, `endpoint`, `attack_type`, `details`, `created_at`)
- `hourly_attack_summary`: attack counts per type and hour, written by the Airflow DAG

The consumer creates `weblogs` and `alerts` automatically on start. The DAG creates `hourly_attack_summary` on its first run.

## Project Structure

```
cyber-threat-detection/
├── airflow-docker/
│   ├── dags/cyber_threat_dag.py   # hourly aggregation + data-quality DAG
│   ├── docker-compose.yml         # Airflow + Postgres
│   └── .env                       # MySQL settings for Airflow (not committed)
├── dashboard/
│   ├── app.py                     # Flask API + dashboard
│   └── templates/index.html
├── docker/
│   └── docker-compose.yml         # Kafka + Zookeeper
├── src/
│   ├── producer.py                # synthetic log generator
│   ├── consumer.py                # detection engine, writes to MySQL
│   ├── test_kafka.py
│   └── test_mysql.py
├── .env                           # MySQL settings for local scripts (not committed)
├── requirements.txt
├── start_demo.bat                 # one-click demo launcher (Windows)
└── README.md
```

## Getting Started

### Prerequisites

- Docker Desktop
- Python 3.8+
- A running MySQL server on the host machine

### 1. Clone the repository

```bash
git clone https://github.com/mdaniyaldev2003-cpu/Complete-real-time-cyber-threat-detection-pipeline.git
cd Complete-real-time-cyber-threat-detection-pipeline
```

### 2. Create the MySQL database and user

```sql
CREATE DATABASE IF NOT EXISTS threat_db;
CREATE USER IF NOT EXISTS 'threat_user'@'%' IDENTIFIED BY 'choose-a-strong-password';
GRANT ALL PRIVILEGES ON threat_db.* TO 'threat_user'@'%';
FLUSH PRIVILEGES;
```

The user is created for host `%` so that the Airflow container can connect through `host.docker.internal`.

### 3. Install the Python dependencies

```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### 4. Configuration

Create a `.env` file in the project root (used by `consumer.py` and `dashboard/app.py`):

```
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_USER=threat_user
MYSQL_PASSWORD=choose-a-strong-password
MYSQL_DATABASE=threat_db
KAFKA_BOOTSTRAP=localhost:9092
```

Create `airflow-docker/.env` (read by Docker Compose and passed to the Airflow containers):

```
MYSQL_HOST=host.docker.internal
MYSQL_PORT=3306
MYSQL_USER=threat_user
MYSQL_PASSWORD=choose-a-strong-password
MYSQL_DATABASE=threat_db
```

Both files are listed in `.gitignore` and must never be committed.

### 5. Run the pipeline

**Quick start (Windows):**

```bat
start_demo.bat
```

**Manual start:**

```bash
# 1. Kafka + Zookeeper
cd docker
docker compose up -d
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic raw-weblogs --partitions 1 --replication-factor 1

# 2. Airflow
cd ../airflow-docker
docker compose up -d

# 3. Consumer, producer and dashboard (three separate terminals)
cd ../src
python consumer.py
python producer.py

cd ../dashboard
python app.py
```

### 6. Open the UIs

- Dashboard: http://127.0.0.1:5000
- Airflow: http://localhost:8082 (local demo login `admin` / `admin123`)

The first Airflow start can take one to two minutes. The DAG `cyber_threat_aggregation` is enabled automatically; use the trigger button to run it immediately instead of waiting for the next hour.

## Useful Queries

```sql
-- Volume of processed logs and raised alerts
SELECT COUNT(*) FROM weblogs;
SELECT COUNT(*) FROM alerts;

-- Alerts by attack type
SELECT attack_type, COUNT(*) FROM alerts GROUP BY attack_type;

-- Output of the hourly Airflow aggregation
SELECT * FROM hourly_attack_summary ORDER BY summary_hour DESC, attack_count DESC;
```

## Notes

- All traffic is synthetic: the generator produces roughly 70% normal and 30% malicious requests.
- The Airflow login in this repository is a local demo credential. Change it before exposing the service anywhere.

## Author

Muhammad Daniyal - [GitHub](https://github.com/mdaniyaldev2003-cpu)