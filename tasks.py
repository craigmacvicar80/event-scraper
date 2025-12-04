import os
import requests
import extruct
import dateparser
import psycopg2
from celery import Celery
from w3lib.html import get_base_url

# Config
app = Celery('tasks', broker=os.getenv('CELERY_BROKER_URL'))
DB_DSN = os.getenv('DB_DSN')

def save_to_db(url, title, start_date):
    try:
        conn = psycopg2.connect(DB_DSN)
        cur = conn.cursor()
        # Create table if not exists (lazy init)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                url TEXT PRIMARY KEY, title TEXT, start_date TIMESTAMPTZ
            );
        """)
        cur.execute("""
            INSERT INTO raw_events (url, title, start_date)
            VALUES (%s, %s, %s)
            ON CONFLICT (url) DO NOTHING;
        """, (url, title, start_date))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"DB Error: {e}")

@app.task
def scrape_event_page(url):
    try:
        resp = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=15)
        base_url = get_base_url(resp.text, resp.url)
        data = extruct.extract(resp.text, base_url=base_url)
        
        # Priority 1: JSON-LD
        for item in data.get('json-ld', []):
            if item.get('@type') == 'Event':
                date = dateparser.parse(item.get('startDate'))
                if date:
                    save_to_db(url, item.get('name'), date)
                    return f"Saved: {url}"
        return f"No JSON-LD: {url}"
    except Exception as e:
        return f"Failed: {e}"