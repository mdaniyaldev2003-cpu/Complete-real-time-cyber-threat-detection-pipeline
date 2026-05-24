import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

# Kafka config
producer = Producer({'bootstrap.servers': 'localhost:9092'})
TOPIC = 'raw-weblogs'

# Sample endpoints & user agents
NORMAL_ENDPOINTS = ['/home', '/about', '/contact', '/products', '/login', '/search?q=laptop']
ATTACK_ENDPOINTS = [
    "/login.php?user=admin' OR '1'='1",
    "/products?cat=1 UNION SELECT username,password FROM users",
    "/admin'--",
    "/search?q=<script>alert(1)</script>",
    "/../../../etc/passwd",
    "/wp-admin/admin-ajax.php?action=revslider_show_image&img=../wp-config.php"
]
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)',
    'curl/7.68.0',
    'python-requests/2.28.0'
]
IPS = ['192.168.1.10', '10.0.0.5', '172.16.0.1', '91.200.12.5', '45.33.32.156', '23.45.67.89']
STATUS_CODES = [200, 301, 404, 500]

def generate_log():
    is_attack = random.random() < 0.3
    if is_attack:
        endpoint = random.choice(ATTACK_ENDPOINTS)
        status = random.choice([401, 403, 500])
    else:
        endpoint = random.choice(NORMAL_ENDPOINTS)
        status = random.choice(STATUS_CODES)

    log = {
        'ip': random.choice(IPS),
        'timestamp': datetime.utcnow().strftime('%d/%b/%Y:%H:%M:%S +0000'),
        'method': random.choice(['GET', 'POST']),
        'endpoint': endpoint,
        'status': status,
        'size': random.randint(200, 5000),
        'user_agent': random.choice(USER_AGENTS)
    }
    return log

def send_to_kafka(log):
    producer.produce(TOPIC, key=log['ip'], value=json.dumps(log))
    producer.poll(0)

print(f"🚀 Producing logs to topic '{TOPIC}'...")
try:
    while True:
        log = generate_log()
        send_to_kafka(log)
        print(f"Sent: {log['ip']} - {log['endpoint']} - {log['status']}")
        time.sleep(random.uniform(0.5, 2.0))
except KeyboardInterrupt:
    producer.flush()
    print("\n🛑 Producer stopped.")