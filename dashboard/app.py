import os
from datetime import datetime

import mysql.connector
from flask import Flask, jsonify, render_template

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    # python-dotenv is optional; plain environment variables work too.
    pass

app = Flask(__name__)


def get_db():
    return mysql.connector.connect(
        host=os.getenv('MYSQL_HOST', '127.0.0.1'),
        port=int(os.getenv('MYSQL_PORT', '3306')),
        user=os.getenv('MYSQL_USER'),
        password=os.getenv('MYSQL_PASSWORD'),
        database=os.getenv('MYSQL_DATABASE', 'threat_db'),
        use_pure=True
    )


def run_query(sql, params=None, one=False):
    """Run a SELECT and return dict rows. The connection is always closed."""
    conn = get_db()
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute(sql, params)
        return cur.fetchone() if one else cur.fetchall()
    finally:
        conn.close()


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/alerts')
def api_alerts():
    rows = run_query("""
        SELECT ip, ts, endpoint, attack_type, details
        FROM alerts
        ORDER BY created_at DESC
        LIMIT 20
    """)
    for row in rows:
        event_time = row['ts']
        row['date'] = event_time.strftime('%Y-%m-%d')
        row['ts'] = event_time.strftime('%H:%M:%S')
    return jsonify(rows)


@app.route('/api/summary')
def api_summary():
    # Time windows use processed_at (set by MySQL), so they always match
    # MySQL's own clock regardless of the timezone used in the log timestamps.
    summary = run_query("""
        SELECT COUNT(*) AS total_attacks,
               COUNT(DISTINCT ip) AS unique_ips
        FROM weblogs
        WHERE is_attack = 1
          AND processed_at >= CURDATE()
    """, one=True)
    top = run_query("""
        SELECT attack_type
        FROM weblogs
        WHERE is_attack = 1
          AND processed_at >= CURDATE()
        GROUP BY attack_type
        ORDER BY COUNT(*) DESC
        LIMIT 1
    """, one=True)
    summary['top_attack'] = top['attack_type'] if top else 'None'
    return jsonify(summary)


@app.route('/api/timeseries')
def api_timeseries():
    # Attacks per minute for the last 30 minutes.
    # Minutes are bucketed as integers and formatted in Python, so the SQL
    # needs no '%' format strings (which are easy to get wrong with the driver).
    rows = run_query("""
        SELECT UNIX_TIMESTAMP(processed_at) DIV 60 AS bucket,
               COUNT(*) AS count
        FROM weblogs
        WHERE is_attack = 1
          AND processed_at >= NOW() - INTERVAL 30 MINUTE
        GROUP BY bucket
        ORDER BY bucket
    """)
    data = [
        {
            'minute': datetime.fromtimestamp(int(r['bucket']) * 60).strftime('%H:%M'),
            'count': r['count'],
        }
        for r in rows
    ]
    return jsonify(data)


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5000, debug=os.getenv('FLASK_DEBUG') == '1')