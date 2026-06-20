"""
setup_rabbitmq.py
Membuat exchange, queue, dan binding di RabbitMQ.
Jalankan SEKALI setelah docker-compose up.
"""

import pika
import time
import sys

RABBITMQ_HOST = 'localhost'
RABBITMQ_PORT = 5672
RABBITMQ_USER = 'admin'
RABBITMQ_PASS = 'admin123'

# Konfigurasi exchange dan queue
EXCHANGE_NAME = 'logs.exchange'
EXCHANGE_TYPE = 'topic'  # topic exchange: routing key bisa pakai wildcard

QUEUES = [
    {
        'name': 'logs.apache',
        'routing_key': 'log.apache'
    },
    {
        'name': 'logs.nginx',
        'routing_key': 'log.nginx'
    },
    {
        'name': 'logs.windows',
        'routing_key': 'log.windows'
    },
    {
        'name': 'logs.linux',
        'routing_key': 'log.linux'
    },
    # Queue tambahan: semua log masuk sini (pakai wildcard #)
    {
        'name': 'logs.all',
        'routing_key': 'log.#'
    }
]


def wait_for_rabbitmq(max_retries=10):
    """Tunggu RabbitMQ siap"""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials
    )
    
    for i in range(max_retries):
        try:
            connection = pika.BlockingConnection(parameters)
            connection.close()
            print(f"[✓] RabbitMQ siap!")
            return True
        except Exception as e:
            print(f"[...] Menunggu RabbitMQ ({i+1}/{max_retries})... {e}")
            time.sleep(3)
    
    return False


def setup():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    # 1. Buat Exchange (topic)
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True  # Survive restart
    )
    print(f"[✓] Exchange dibuat: '{EXCHANGE_NAME}' (type: {EXCHANGE_TYPE})")

    # 2. Buat Queue + Binding untuk setiap log source
    for q in QUEUES:
        # Declare queue (durable = tetap ada walau RabbitMQ restart)
        channel.queue_declare(
            queue=q['name'],
            durable=True
        )
        
        # Bind queue ke exchange dengan routing key
        channel.queue_bind(
            exchange=EXCHANGE_NAME,
            queue=q['name'],
            routing_key=q['routing_key']
        )
        
        print(f"[✓] Queue '{q['name']}' → routing_key: '{q['routing_key']}'")

    connection.close()
    print("\n[✓] Setup RabbitMQ selesai!")
    print(f"    Management UI: http://localhost:15672 (admin/admin123)")
    print(f"    Exchange: {EXCHANGE_NAME}")
    print(f"    Queues: {[q['name'] for q in QUEUES]}")


if __name__ == '__main__':
    print("=== Setup RabbitMQ ===")
    
    if not wait_for_rabbitmq():
        print("[✗] RabbitMQ tidak dapat dijangkau. Pastikan docker-compose sudah running.")
        sys.exit(1)
    
    setup()
