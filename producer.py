"""
producer.py
Membaca / men-generate log dari berbagai source dan mengirimnya ke RabbitMQ.

Log Sources yang disimulasikan:
  - Apache Access Log
  - Nginx Access Log
  - Windows Event Log
  - Linux Syslog

Jalankan: python producer.py
"""

import pika
import json
import time
import random
import datetime
import threading
import os

# ── Konfigurasi ────────────────────────────────────────────────────────────────
RABBITMQ_HOST = 'localhost'
RABBITMQ_PORT = 5672
RABBITMQ_USER = 'admin'
RABBITMQ_PASS = 'admin123'
EXCHANGE_NAME  = 'logs.exchange'

# Mode: 'simulate' = generate log palsu | 'file' = baca dari file nyata
MODE = 'simulate'

# Path log nyata (dipakai kalau MODE = 'file')
LOG_FILES = {
    'apache':  '/var/log/apache2/access.log',
    'nginx':   '/var/log/nginx/access.log',
    'linux':   '/var/log/syslog',
    # Windows: tidak bisa langsung baca file, pakai pywin32
}

# ── Data untuk simulasi ────────────────────────────────────────────────────────
SAMPLE_IPS     = ['192.168.1.1','10.0.0.5','172.16.0.3','203.0.113.42','198.51.100.7']
SAMPLE_URLS    = ['/','/ index.html','/api/users','/api/data','/login','/static/app.js','/admin']
HTTP_METHODS   = ['GET','POST','PUT','DELETE']
HTTP_STATUS    = [200,200,200,301,304,400,401,403,404,500]
USER_AGENTS    = [
    'Mozilla/5.0 (Windows NT 10.0)',
    'curl/7.68.0',
    'Python-requests/2.28',
    'Apache-HttpClient/4.5',
]
WINDOWS_EVENTS = [
    (4624, 'Information', 'An account was successfully logged on.'),
    (4625, 'Warning',     'An account failed to log on.'),
    (4634, 'Information', 'An account was logged off.'),
    (4648, 'Information', 'A logon was attempted using explicit credentials.'),
    (4720, 'Information', 'A user account was created.'),
    (7036, 'Information', 'The Windows Update service entered the running state.'),
    (1102, 'Warning',     'The audit log was cleared.'),
]
SYSLOG_SERVICES = ['sshd','kernel','cron','sudo','systemd','NetworkManager']
SYSLOG_MESSAGES = [
    'Started session for user {user}.',
    'Failed password for {user} from {ip} port {port}',
    'Accepted password for {user} from {ip} port {port}',
    'New connection from {ip}',
    'Connection closed by {ip}',
    'sudo: {user} : TTY=pts/0 ; PWD=/home/{user} ; USER=root ; COMMAND=/bin/bash',
]
SYSLOG_LEVELS  = ['INFO','WARNING','ERROR','CRITICAL','DEBUG']
SAMPLE_USERS   = ['root','admin','ubuntu','john','deploy']


# ── Generator log ─────────────────────────────────────────────────────────────

def now_iso():
    return datetime.datetime.utcnow().isoformat() + 'Z'

def generate_apache_log():
    ip      = random.choice(SAMPLE_IPS)
    method  = random.choice(HTTP_METHODS)
    url     = random.choice(SAMPLE_URLS)
    status  = random.choice(HTTP_STATUS)
    size    = random.randint(200, 50000)
    agent   = random.choice(USER_AGENTS)
    ts      = datetime.datetime.utcnow().strftime('%d/%b/%Y:%H:%M:%S +0000')
    raw     = f'{ip} - - [{ts}] "{method} {url} HTTP/1.1" {status} {size} "-" "{agent}"'
    return {
        '@timestamp':  now_iso(),
        'source':      'apache',
        'log_type':    'access',
        'raw_message': raw,
        'client_ip':   ip,
        'method':      method,
        'url':         url,
        'status_code': status,
        'bytes_sent':  size,
        'user_agent':  agent,
        'severity':    'ERROR' if status >= 500 else ('WARNING' if status >= 400 else 'INFO'),
    }

def generate_nginx_log():
    ip      = random.choice(SAMPLE_IPS)
    method  = random.choice(HTTP_METHODS)
    url     = random.choice(SAMPLE_URLS)
    status  = random.choice(HTTP_STATUS)
    size    = random.randint(100, 30000)
    agent   = random.choice(USER_AGENTS)
    ts      = datetime.datetime.utcnow().strftime('%d/%b/%Y:%H:%M:%S +0000')
    rt      = round(random.uniform(0.001, 2.5), 3)
    raw     = f'{ip} - - [{ts}] "{method} {url} HTTP/1.1" {status} {size} "-" "{agent}" rt={rt}'
    return {
        '@timestamp':     now_iso(),
        'source':         'nginx',
        'log_type':       'access',
        'raw_message':    raw,
        'client_ip':      ip,
        'method':         method,
        'url':            url,
        'status_code':    status,
        'bytes_sent':     size,
        'user_agent':     agent,
        'response_time':  rt,
        'severity':       'ERROR' if status >= 500 else ('WARNING' if status >= 400 else 'INFO'),
    }

def generate_windows_log():
    event_id, level, msg = random.choice(WINDOWS_EVENTS)
    user = random.choice(SAMPLE_USERS)
    return {
        '@timestamp':  now_iso(),
        'source':      'windows',
        'log_type':    'event',
        'raw_message': f'EventID={event_id} Level={level} Message={msg}',
        'event_id':    event_id,
        'level':       level,
        'message':     msg,
        'username':    user,
        'hostname':    f'WIN-{random.randint(1000,9999)}',
        'severity':    'ERROR' if level == 'Error' else ('WARNING' if level == 'Warning' else 'INFO'),
    }

def generate_linux_syslog():
    service = random.choice(SYSLOG_SERVICES)
    user    = random.choice(SAMPLE_USERS)
    ip      = random.choice(SAMPLE_IPS)
    port    = random.randint(30000, 65535)
    tmpl    = random.choice(SYSLOG_MESSAGES)
    msg     = tmpl.format(user=user, ip=ip, port=port)
    level   = random.choice(SYSLOG_LEVELS)
    ts      = datetime.datetime.utcnow().strftime('%b %d %H:%M:%S')
    raw     = f'{ts} localhost {service}[{random.randint(100,9999)}]: {msg}'
    return {
        '@timestamp':  now_iso(),
        'source':      'linux',
        'log_type':    'syslog',
        'raw_message': raw,
        'service':     service,
        'message':     msg,
        'hostname':    'localhost',
        'severity':    level,
    }

GENERATORS = {
    'apache':  generate_apache_log,
    'nginx':   generate_nginx_log,
    'windows': generate_windows_log,
    'linux':   generate_linux_syslog,
}


# ── Producer ──────────────────────────────────────────────────────────────────

def get_connection():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters  = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=600,
    )
    return pika.BlockingConnection(parameters)


def publish_log(channel, source: str, log_data: dict):
    routing_key = f'log.{source}'
    message     = json.dumps(log_data)
    
    channel.basic_publish(
        exchange    = EXCHANGE_NAME,
        routing_key = routing_key,
        body        = message,
        properties  = pika.BasicProperties(
            delivery_mode = 2,        # Persistent message
            content_type  = 'application/json',
        )
    )
    print(f"[→] [{source.upper():7}] {log_data['@timestamp']} | {log_data.get('severity','INFO'):8} | {log_data.get('raw_message','')[:80]}")


def simulate_logs(interval: float = 1.0):
    """Mode simulasi: generate dan kirim log tiap interval detik"""
    print(f"\n[✓] Mode: SIMULATE | Interval: {interval}s")
    print(f"[✓] Mengirim ke Exchange: {EXCHANGE_NAME}")
    print(f"    Tekan Ctrl+C untuk berhenti.\n")

    connection = get_connection()
    channel    = connection.channel()
    
    try:
        while True:
            # Random pilih salah satu source setiap iterasi
            source    = random.choice(list(GENERATORS.keys()))
            log_data  = GENERATORS[source]()
            publish_log(channel, source, log_data)
            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n[✓] Producer dihentikan.")
    finally:
        connection.close()


def read_and_send_file(source: str, filepath: str, channel):
    """Mode file: baca log dari file nyata (tail-like)"""
    if not os.path.exists(filepath):
        print(f"[!] File tidak ditemukan: {filepath}")
        return
    
    print(f"[✓] Membaca {source}: {filepath}")
    with open(filepath, 'r') as f:
        # Langsung ke akhir file (tail mode)
        f.seek(0, 2)
        while True:
            line = f.readline()
            if line:
                log_data = {
                    '@timestamp':  now_iso(),
                    'source':      source,
                    'raw_message': line.strip(),
                    'severity':    'INFO',
                }
                publish_log(channel, source, log_data)
            else:
                time.sleep(0.5)


def read_files_mode():
    """Mode file: baca semua log file secara paralel"""
    print(f"\n[✓] Mode: FILE READ")
    connection = get_connection()
    channel    = connection.channel()
    
    threads = []
    for source, filepath in LOG_FILES.items():
        t = threading.Thread(
            target=read_and_send_file,
            args=(source, filepath, channel),
            daemon=True
        )
        t.start()
        threads.append(t)
    
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\n[✓] Producer dihentikan.")
    finally:
        connection.close()


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == '__main__':
    print("=== LOG PRODUCER ===")
    print(f"Connecting ke RabbitMQ: {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    
    if MODE == 'simulate':
        simulate_logs(interval=0.5)   # kirim log tiap 0.5 detik
    elif MODE == 'file':
        read_files_mode()
    else:
        print(f"[✗] Mode tidak dikenal: {MODE}")
