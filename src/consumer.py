import json
import os
import re
from collections import defaultdict, deque
from datetime import datetime, timedelta
import mysql.connector
from confluent_kafka import Consumer, KafkaException
import boto3

# ----------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------
KAFKA_TOPIC = 'raw-weblogs'
GROUP_ID = 'threat-detection-group'
MAX_FAILED_LOGINS = 5
WINDOW_SECONDS = 60

# Attack regex patterns
SQLI_PATTERNS = re.compile(r"(UNION\s+SELECT|SELECT\s+.*FROM|' OR '1'='1|--|/\*.*\*/|information_schema)", re.IGNORECASE)
XSS_PATTERNS = re.compile(r"(<script>|onerror=|onload=|alert\(.*\))", re.IGNORECASE)
DIR_TRAV_PATTERN = re.compile(r"(\.\./|\.\.\\)", re.IGNORECASE)

# ---- AWS S3 Config (HARDCODED – CHANGE THESE!) ----
S3_BUCKET = 'cyber-threat-logs-daniyal'        # <-- apna bucket name
S3_PREFIX = 'weblogs'
s3_client = boto3.client('s3', region_name='eu-north-1')

# ----------------------------------------------------------------------
# MySQL connection
def get_db():
    return mysql.connector.connect(
        host='127.0.0.1',
        port=3306,
        user='threat_user',
        password='Dani@2003',
        database='threat_db',
        use_pure=True
    )

# ----------------------------------------------------------------------
# Auto‑create tables
def init_db():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS weblogs (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            ip VARCHAR(45),
            ts TIMESTAMP,
            method VARCHAR(10),
            endpoint TEXT,
            status INT,
            size INT,
            user_agent TEXT,
            is_attack BOOLEAN DEFAULT FALSE,
            attack_type VARCHAR(50) NULL,
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            ip VARCHAR(45),
            ts TIMESTAMP,
            endpoint TEXT,
            attack_type VARCHAR(50),
            details TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Database tables ready.")

# ----------------------------------------------------------------------
# Threat detection
def detect_attack(endpoint, status):
    if SQLI_PATTERNS.search(endpoint):
        return True, 'SQL Injection'
    if XSS_PATTERNS.search(endpoint):
        return True, 'XSS'
    if DIR_TRAV_PATTERN.search(endpoint):
        return True, 'Directory Traversal'
    return False, None

login_fails = defaultdict(deque)

def check_brute_force(ip, endpoint, status):
    if 'login' in endpoint.lower() and status in (401, 403):
        now = datetime.utcnow()
        login_fails[ip].append(now)
        while login_fails[ip] and login_fails[ip][0] < now - timedelta(seconds=WINDOW_SECONDS):
            login_fails[ip].popleft()
        if len(login_fails[ip]) >= MAX_FAILED_LOGINS:
            login_fails[ip].clear()
            return True
    return False

# ----------------------------------------------------------------------
# Main consumer loop
def main():
    init_db()

    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    consumer.subscribe([KAFKA_TOPIC])
    print(f"🛡️  Consumer started, listening on '{KAFKA_TOPIC}'...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            raw = json.loads(msg.value().decode('utf-8'))
            ip = raw['ip']
            ts_raw = raw['timestamp']
            ts = datetime.strptime(ts_raw, '%d/%b/%Y:%H:%M:%S +0000')
            method = raw['method']
            endpoint = raw['endpoint']
            status = raw['status']
            size = raw['size']
            user_agent = raw['user_agent']

            is_attack, attack_type = detect_attack(endpoint, status)
            if not is_attack and check_brute_force(ip, endpoint, status):
                is_attack = True
                attack_type = 'Brute Force'

            conn = get_db()
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO weblogs (ip, ts, method, endpoint, status, size, user_agent, is_attack, attack_type)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (ip, ts, method, endpoint, status, size, user_agent, is_attack, attack_type))
            conn.commit()

            if is_attack:
                cur.execute("""
                    INSERT INTO alerts (ip, ts, endpoint, attack_type, details)
                    VALUES (%s, %s, %s, %s, %s)
                """, (ip, ts, endpoint, attack_type, f"Status: {status}, UA: {user_agent}"))
                conn.commit()
                print(f"⚠️  ALERT [{attack_type}] from {ip} -> {endpoint} (status {status})")
            else:
                print(f"   OK    {ip} -> {endpoint} ({status})")

            # ---- S3 Upload (after MySQL) ----
            try:
                s3_key = f"{S3_PREFIX}/year={ts.year}/month={ts.month:02d}/day={ts.day:02d}/hour={ts.strftime('%H')}/{ts.strftime('%Y%m%d%H%M%S')}_{ip}.json"
                log_json = json.dumps({
                    'ip': ip,
                    'timestamp': ts.isoformat(),
                    'method': method,
                    'endpoint': endpoint,
                    'status': status,
                    'size': size,
                    'user_agent': user_agent,
                    'is_attack': is_attack,
                    'attack_type': attack_type
                })
                s3_client.put_object(
                    Bucket=S3_BUCKET,
                    Key=s3_key,
                    Body=log_json,
                    ContentType='application/json'
                )
            except Exception as e:
                print(f"S3 upload error: {e}")

            cur.close()
            conn.close()

    except KeyboardInterrupt:
        consumer.close()
        print("\n🛑 Consumer stopped.")

if __name__ == '__main__':
    main()