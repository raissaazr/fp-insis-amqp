"""
consumer.py
Mengonsumsi pesan dari RabbitMQ dan mengindeks log ke Elasticsearch.

Flow: RabbitMQ (logs.all) → parse → Elasticsearch index

Jalankan: python consumer.py
"""

import pika
import json
import time
import sys
from datetime import datetime
from elasticsearch import Elasticsearch

# ── Konfigurasi ────────────────────────────────────────────────────────────────
RABBITMQ_HOST  = 'localhost'
RABBITMQ_PORT  = 5672
RABBITMQ_USER  = 'admin'
RABBITMQ_PASS  = 'admin123'

ES_HOST        = 'localhost'
ES_PORT        = 9200

# Consumer mendengarkan queue 'logs.all' yang menerima semua log (routing_key: log.#)
QUEUE_NAME     = 'logs.all'

# Nama index Elasticsearch (format: logs-YYYY.MM.DD)
def get_index_name(source: str = 'all') -> str:
    date_str = datetime.utcnow().strftime('%Y.%m.%d')
    return f'syslog-{source}-{date_str}'


# ── Elasticsearch Setup ────────────────────────────────────────────────────────

def create_es_client() -> Elasticsearch:
    es = Elasticsearch(
        f'http://{ES_HOST}:{ES_PORT}',
        request_timeout=60,
        retry_on_timeout=True,
        max_retries=3
    )
    return es


def ensure_index(es: Elasticsearch, index_name: str):
    """Buat index + mapping kalau belum ada"""
    if es.indices.exists(index=index_name):
        return
    
    mapping = {
        'mappings': {
            'properties': {
                '@timestamp':    {'type': 'date'},
                'source':        {'type': 'keyword'},
                'log_type':      {'type': 'keyword'},
                'severity':      {'type': 'keyword'},
                'raw_message':   {'type': 'text'},
                'client_ip':     {'type': 'ip'},
                'method':        {'type': 'keyword'},
                'url':           {'type': 'keyword'},
                'status_code':   {'type': 'integer'},
                'bytes_sent':    {'type': 'long'},
                'response_time': {'type': 'float'},
                'user_agent':    {'type': 'text'},
                'event_id':      {'type': 'integer'},
                'level':         {'type': 'keyword'},
                'message':       {'type': 'text'},
                'username':      {'type': 'keyword'},
                'hostname':      {'type': 'keyword'},
                'service':       {'type': 'keyword'},
            }
        },
        'settings': {
            'number_of_shards':   1,
            'number_of_replicas': 0,
        }
    }
    
    es.indices.create(index=index_name, body=mapping)
    print(f"[✓] Index Elasticsearch dibuat: {index_name}")


def index_to_elasticsearch(es: Elasticsearch, log_data: dict) -> bool:
    """Kirim satu dokumen log ke Elasticsearch"""
    source     = log_data.get('source', 'unknown')
    index_name = get_index_name(source)
    
    try:
        ensure_index(es, index_name)
        response = es.index(index=index_name, document=log_data)
        return response['result'] in ('created', 'updated')
    except Exception as e:
        print(f"[✗] Gagal index ke ES: {e}")
        return False


# ── RabbitMQ Consumer ──────────────────────────────────────────────────────────

def wait_for_services(es: Elasticsearch, max_retries: int = 15):
    print("[...] Menunggu Elasticsearch...")
    for i in range(max_retries):
        try:
            info = es.info()
            print(f"[✓] Elasticsearch siap! Version: {info['version']['number']}")
            return
        except Exception as e:
            print(f"    Retry {i+1}/{max_retries}... {e}")
            time.sleep(3)
    print("[✗] Elasticsearch tidak bisa dijangkau.")
    sys.exit(1)

def on_message(channel, method, properties, body, es: Elasticsearch):
    """Callback dipanggil setiap ada pesan masuk dari RabbitMQ"""
    try:
        log_data = json.loads(body.decode('utf-8'))
        source   = log_data.get('source', 'unknown')
        severity = log_data.get('severity', 'INFO')
        msg      = log_data.get('raw_message', '')[:80]
        
        success = index_to_elasticsearch(es, log_data)
        
        if success:
            print(f"[←] [{source.upper():7}] {severity:8} | {msg}")
            # ACK: beritahu RabbitMQ pesan sudah diproses
            channel.basic_ack(delivery_tag=method.delivery_tag)
        else:
            # NACK: kembalikan ke queue untuk dicoba lagi
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            print(f"[!] Pesan dikembalikan ke queue.")
            
    except json.JSONDecodeError as e:
        print(f"[✗] JSON tidak valid: {e}")
        channel.basic_ack(delivery_tag=method.delivery_tag)  # buang pesan rusak
    except Exception as e:
        print(f"[✗] Error: {e}")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def start_consumer(es: Elasticsearch):
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters  = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=600,
    )
    
    connection = pika.BlockingConnection(parameters)
    channel    = connection.channel()
    
    # QoS: proses max 1 pesan sekaligus (fair dispatch)
    channel.basic_qos(prefetch_count=1)
    
    # Daftarkan callback
    channel.basic_consume(
        queue=QUEUE_NAME,
        on_message_callback=lambda ch, method, props, body: on_message(ch, method, props, body, es)
    )
    
    print(f"\n[✓] Consumer aktif. Mendengarkan queue: '{QUEUE_NAME}'")
    print(f"[✓] Menyimpan ke Elasticsearch: http://{ES_HOST}:{ES_PORT}")
    print(f"    Tekan Ctrl+C untuk berhenti.\n")
    
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[✓] Consumer dihentikan.")
        channel.stop_consuming()
    finally:
        connection.close()


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == '__main__':
    print("=== LOG CONSUMER ===")
    
    es = create_es_client()
    wait_for_services(es)
    start_consumer(es)
