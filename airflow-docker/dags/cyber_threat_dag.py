import os
from datetime import datetime, timedelta

import mysql.connector
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'start_date': datetime(2026, 5, 20),
}

dag = DAG(
    'cyber_threat_aggregation',
    default_args=default_args,
    description='Aggregate cyber threat data hourly',
    schedule_interval='@hourly',
    catchup=False,
)

# Start of the current clock hour, in MySQL server time.
HOUR_START_SQL = "TIMESTAMP(CURDATE(), MAKETIME(HOUR(NOW()), 0, 0))"


def get_db():
    # Inside Docker, host.docker.internal reaches the MySQL server on the Windows host.
    return mysql.connector.connect(
        host=os.getenv('MYSQL_HOST', 'host.docker.internal'),
        port=int(os.getenv('MYSQL_PORT', '3306')),
        user=os.getenv('MYSQL_USER'),
        password=os.getenv('MYSQL_PASSWORD'),
        database=os.getenv('MYSQL_DATABASE', 'threat_db'),
        use_pure=True
    )


def hourly_attack_summary():
    """Count attacks per type over the last hour and store the result in MySQL."""
    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS hourly_attack_summary (
                summary_hour DATETIME NOT NULL,
                attack_type VARCHAR(50) NOT NULL,
                attack_count INT NOT NULL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                PRIMARY KEY (summary_hour, attack_type)
            )
        """)

        # processed_at is set by MySQL itself, so it is always comparable with NOW().
        # The event timestamp (ts) comes from the producer and may use a different timezone.
        cur.execute(f"""
            INSERT INTO hourly_attack_summary (summary_hour, attack_type, attack_count)
            SELECT {HOUR_START_SQL}, attack_type, COUNT(*)
            FROM weblogs
            WHERE is_attack = 1
              AND processed_at >= NOW() - INTERVAL 1 HOUR
            GROUP BY attack_type
            ON DUPLICATE KEY UPDATE attack_count = VALUES(attack_count)
        """)
        conn.commit()

        cur.execute(f"""
            SELECT attack_type, attack_count
            FROM hourly_attack_summary
            WHERE summary_hour = {HOUR_START_SQL}
            ORDER BY attack_count DESC
        """)
        rows = cur.fetchall()
        print("Hourly Attack Summary:")
        if not rows:
            print("No attacks recorded in the last hour.")
        for attack_type, cnt in rows:
            print(f"{attack_type}: {cnt}")
    finally:
        cur.close()
        conn.close()


def data_quality_check():
    """Warn if no logs have been ingested recently."""
    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT COUNT(*) FROM weblogs
            WHERE processed_at >= NOW() - INTERVAL 10 MINUTE
        """)
        count = cur.fetchone()[0]
        if count == 0:
            print("WARNING: No logs received in last 10 minutes!")
        else:
            print(f"Data quality OK. {count} logs received in last 10 mins.")
    finally:
        cur.close()
        conn.close()


t1 = PythonOperator(
    task_id='hourly_attack_summary',
    python_callable=hourly_attack_summary,
    dag=dag,
)

t2 = PythonOperator(
    task_id='data_quality_check',
    python_callable=data_quality_check,
    dag=dag,
)

t1 >> t2