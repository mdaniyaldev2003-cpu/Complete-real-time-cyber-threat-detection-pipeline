from flask import Flask, render_template, jsonify
import mysql.connector
from datetime import datetime, timedelta
from collections import Counter

app = Flask(__name__)

def get_db():
    return mysql.connector.connect(
        host='127.0.0.1',
        port=3306,
        user='threat_user',
        password='Dani@2003',
        database='threat_db',
        use_pure=True
    )

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/alerts')
def api_alerts():
    conn = get_db()
    cur = conn.cursor(dictionary=True)
    cur.execute("""
        SELECT ip, ts, endpoint, attack_type, details
        FROM alerts
        ORDER BY created_at DESC
        LIMIT 20
    """)
    rows = cur.fetchall()
    for row in rows:
        row['ts'] = row['ts'].strftime('%H:%M:%S')
        row['date'] = row['ts']  # for display
    cur.close()
    conn.close()
    return jsonify(rows)

@app.route('/api/summary')
def api_summary():
    conn = get_db()
    cur = conn.cursor(dictionary=True)
    today = datetime.utcnow().strftime('%Y-%m-%d')
    cur.execute("""
        SELECT
            (SELECT COUNT(*) FROM weblogs WHERE is_attack=1 AND DATE(ts)=%s) as total_attacks,
            (SELECT COUNT(DISTINCT ip) FROM weblogs WHERE is_attack=1 AND DATE(ts)=%s) as unique_ips,
            (SELECT attack_type FROM weblogs WHERE is_attack=1 AND DATE(ts)=%s GROUP BY attack_type ORDER BY COUNT(*) DESC LIMIT 1) as top_attack
    """, (today, today, today))
    summary = cur.fetchone()
    if summary and summary['top_attack'] is None:
        summary['top_attack'] = 'None'
    cur.close()
    conn.close()
    return jsonify(summary)

@app.route('/api/timeseries')
def api_timeseries():
    conn = get_db()
    cur = conn.cursor(dictionary=True)
    # Attacks per minute for last 30 minutes
    cur.execute("""
        SELECT DATE_FORMAT(ts, '%%H:%%i') as minute, COUNT(*) as count
        FROM weblogs
        WHERE is_attack=1 AND ts >= NOW() - INTERVAL 30 MINUTE
        GROUP BY minute
        ORDER BY minute
    """)
    data = cur.fetchall()
    cur.close()
    conn.close()
    return jsonify(data)

if __name__ == '__main__':
    app.run(debug=True, port=5000)