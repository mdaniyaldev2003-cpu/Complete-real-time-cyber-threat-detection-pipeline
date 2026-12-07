import json
import os
import re
from collections import defaultdict, deque
from datetime import datetime, timedelta

import mysql.connector
from confluent_kafka import Consumer, KafkaException

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    # python-dotenv is optional; plain environment variables work too.
    pass

# ----------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
KAFKA_TOPIC = 'raw-weblogs'
GROUP_ID = 'threat-detection-group'
MAX_FAILED_LOGINS = 5
WINDOW_SECONDS = 60

# Attack regex patterns
SQLI_PATTERNS = re.compile(r"(UNION\s+SELECT|SELECT\s+.*FROM|' OR '1'='1|--|/\*.*\*/|information_schema)", re.IGNORECASE)
XSS_PATTERNS = re.compile(r"(<script>|onerror=|onload=|alert\(.*\))", re.IGNORECASE)
DIR_TRAV_PATTERN = re.compile(r"(\.\./|\.\.\\)", re.IGNORECASE)


# ----------------------------------------------------------------------
# MySQL connection (credentials come from environment variables / .env)
# ----------------------------------------------------------------------
def get_db():
    return mysql.connector.connect(
        host=os.getenv('MYSQL_HOST', 'localhost'),
        port=int(os.getenv('MYSQL_PORT', '3306')),
        user=os.getenv('MYSQL_USER'),
        password=os.getenv('MYSQL_PASSWORD'),
        database=os.getenv('MYSQL_DATABASE', 'threat_db'),
        use_pure=True
    )


# ----------------------------------------------------------------------
# Auto-create tables
# ----------------------------------------------------------------------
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
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            INDEX idx_weblogs_processed_at (processed_at),
            INDEX idx_weblogs_attack (is_attack, attack_type)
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
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            INDEX idx_alerts_created_at (created_at)
        )
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("✅ Database tables ready.")


# ----------------------------------------------------------------------
# Threat detection
# ----------------------------------------------------------------------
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
    """Flag an IP after MAX_FAILED_LOGINS failed logins within WINDOW_SECONDS."""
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
# ----------------------------------------------------------------------
def main():
    init_db()

    # One long-lived connection instead of a new connection per message.
    conn = get_db()

    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP,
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

            # Skip malformed messages instead of crashing the consumer.
            try:
                raw = json.loads(msg.value().decode('utf-8'))
                ip = raw['ip']
                ts = datetime.strptime(raw['timestamp'], '%d/%b/%Y:%H:%M:%S +0000')
                method = raw['method']
                endpoint = raw['endpoint']
                status = raw['status']
                size = raw['size']
                user_agent = raw['user_agent']
            except (ValueError, KeyError, TypeError) as e:
                print(f"Skipping malformed message: {e}")
                continue

            is_attack, attack_type = detect_attack(endpoint, status)
            if not is_attack and check_brute_force(ip, endpoint, status):
                is_attack = True
                attack_type = 'Brute Force'

            # Reconnect automatically if MySQL dropped the idle connection.
            conn.ping(reconnect=True, attempts=3, delay=1)
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO weblogs (ip, ts, method, endpoint, status, size, user_agent, is_attack, attack_type)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (ip, ts, method, endpoint, status, size, user_agent, is_attack, attack_type))

            if is_attack:
                cur.execute("""
                    INSERT INTO alerts (ip, ts, endpoint, attack_type, details)
                    VALUES (%s, %s, %s, %s, %s)
                """, (ip, ts, endpoint, attack_type, f"Status: {status}, UA: {user_agent}"))

            # Single commit: the log row and its alert are saved together.
            conn.commit()
            cur.close()

            if is_attack:
                print(f"⚠️  ALERT [{attack_type}] from {ip} -> {endpoint} (status {status})")
            else:
                print(f"   OK    {ip} -> {endpoint} ({status})")

    except KeyboardInterrupt:
        print("\n🛑 Consumer stopped.")
    finally:
        consumer.close()
        conn.close()


if __name__ == '__main__':
    main()