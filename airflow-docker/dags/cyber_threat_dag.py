from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import mysql.connector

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

def get_db():
    return mysql.connector.connect(
        host='host.docker.internal',   # Docker se Windows MySQL tak pahunch
        port=3306,
        user='threat_user',
        password='Dani@2003',
        database='threat_db',
        use_pure=True
    )

def hourly_attack_summary():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        SELECT attack_type, COUNT(*) as cnt
        FROM weblogs
        WHERE is_attack = 1
          AND ts >= NOW() - INTERVAL 1 HOUR
        GROUP BY attack_type
    """)
    rows = cur.fetchall()
    print("Hourly Attack Summary:")
    for attack_type, cnt in rows:
        print(f"{attack_type}: {cnt}")
    cur.close()
    conn.close()

def data_quality_check():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        SELECT COUNT(*) FROM weblogs
        WHERE ts >= NOW() - INTERVAL 10 MINUTE
    """)
    count = cur.fetchone()[0]
    if count == 0:
        print("WARNING: No logs received in last 10 minutes!")
    else:
        print(f"Data quality OK. {count} logs received in last 10 mins.")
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