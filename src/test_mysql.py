import mysql.connector
import os
from dotenv import load_dotenv
load_dotenv('../config/.env')   # .env file config folder mein hai

conn = mysql.connector.connect(
    host=os.getenv('MYSQL_HOST'),
    port=os.getenv('MYSQL_PORT'),
    user=os.getenv('MYSQL_USER'),
    password=os.getenv('MYSQL_PASSWORD'),
    database=os.getenv('MYSQL_DB')
)
cursor = conn.cursor()
cursor.execute("SELECT 1")
print("MySQL connection OK, result:", cursor.fetchone())
cursor.close()
conn.close()