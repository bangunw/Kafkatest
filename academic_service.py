from flask import Flask, request, jsonify
import threading
import json
import os
import sys
import logging
from kafka import KafkaConsumer, ConsumerRebalanceListener

from config import db_connect, KAFKA_BOOTSTRAP

log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)

app = Flask(__name__)

UPSERT_SQL = """
    INSERT INTO students (student_id, krs_status, updated_at)
    VALUES (%s, 'AKTIF', clock_timestamp())
    ON CONFLICT (student_id)
    DO UPDATE SET krs_status = 'AKTIF', updated_at = clock_timestamp()
"""

def get_db_connection():
    return db_connect('academic_db')

def log_service_event(event, detail=None):
    """Catat event siklus hidup service (start, partitions_assigned) dengan timestamp DB."""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("INSERT INTO service_events (event, detail) VALUES (%s, %s)", (event, detail))
        conn.commit()
        cur.close(); conn.close()
    except Exception as e:
        print(f" [service_events error]: {e}", flush=True)

@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "ok"}), 200

@app.route('/academic/activate', methods=['POST'])
def activate_krs():
    data = request.json
    student_id = data['student_id']

    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(UPSERT_SQL, (student_id,))
        conn.commit()
        return jsonify({"status": "KRS Aktif"}), 200
    finally:
        cur.close()
        conn.close()

class AssignmentListener(ConsumerRebalanceListener):
    def on_partitions_revoked(self, revoked):
        pass

    def on_partitions_assigned(self, assigned):
        print(f" [*] Partitions assigned: {assigned}", flush=True)
        log_service_event('partitions_assigned', str(sorted(p.partition for p in assigned)))

def start_kafka_consumer():
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='academic-service-group',
            # Dibuat eksplisit: kafka-python >= 2.1 memakai default 45 s (v1 memakai
            # kafka-python 2.0.x dengan default 10 s). Session timeout menentukan berapa lama
            # broker menunggu consumer lama yang mati sebelum rebalance -> consumer baru siap.
            session_timeout_ms=10000,
            heartbeat_interval_ms=3000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
        )
        consumer.subscribe(['unsoed_finance.public.outbox'], listener=AssignmentListener())
        print(" [*] Academic Service: Consumer Kafka Berjalan...", flush=True)
        for message in consumer:
            val = message.value
            if val and 'payload' in val and val['payload'] and 'after' in val['payload'] and val['payload']['after']:
                after_data = val['payload']['after']
                outbox_id = after_data.get('id')
                outbox_payload = json.loads(after_data['payload'])
                student_id = outbox_payload.get('student_id')

                if student_id:
                    # Sama seperti v1: satu koneksi DB per pesan.
                    conn = get_db_connection()
                    cur = conn.cursor()
                    # consumed_events TANPA UNIQUE: setiap penerimaan dicatat agar duplikat terhitung.
                    cur.execute("INSERT INTO consumed_events (outbox_id, student_id) VALUES (%s, %s)",
                                (outbox_id, student_id))
                    cur.execute(UPSERT_SQL, (student_id,))
                    conn.commit()
                    cur.close()
                    conn.close()
    except Exception as e:
        print(f" [Kafka Error]: {e}", flush=True)

if __name__ == '__main__':
    mode = os.environ.get('ACADEMIC_MODE', '1')
    if len(sys.argv) > 2 and sys.argv[1] == '--mode':
        mode = sys.argv[2]

    log_service_event('started', f'mode={mode}')
    if mode == '2':
        print("[+] Menjalankan Mode Consumer Kafka (Outbox Pattern)", flush=True)
        threading.Thread(target=start_kafka_consumer, daemon=True).start()
    else:
        print("[+] Menjalankan Mode Dual Write (Hanya HTTP API)", flush=True)

    app.run(host='127.0.0.1', port=5002, debug=False, use_reloader=False, threaded=True)
