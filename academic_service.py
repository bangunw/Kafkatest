from flask import Flask, request, jsonify
import psycopg2
import threading
import json
import sys
import logging
from kafka import KafkaConsumer



log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)

app = Flask(__name__)

def get_db_connection():
    return psycopg2.connect(host='localhost', database='academic_db', user='postgres', password='testit123')

@app.route('/academic/activate', methods=['POST'])
def activate_krs():
    data = request.json
    student_id = data['student_id']
    
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO students (student_id, krs_status) 
            VALUES (%s, 'AKTIF') 
            ON CONFLICT (student_id) 
            DO UPDATE SET krs_status = 'AKTIF'
        """, (student_id,))
        conn.commit()
        return jsonify({"status": "KRS Aktif"}), 200
    finally:
        cur.close()
        conn.close()

def start_kafka_consumer():
    try:
        consumer = KafkaConsumer(
            'unsoed_finance.public.outbox',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='academic-service-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
        )
        print(" [*] Academic Service: Consumer Kafka Berjalan...")
        for message in consumer:
            val = message.value
            if val and 'payload' in val and val['payload'] and 'after' in val['payload'] and val['payload']['after']:
                after_data = val['payload']['after']
                outbox_payload = json.loads(after_data['payload'])
                student_id = outbox_payload.get('student_id')
                
                if student_id:
                    conn = get_db_connection()
                    cur = conn.cursor()
                    cur.execute("""
                        INSERT INTO students (student_id, krs_status) 
                        VALUES (%s, 'AKTIF') 
                        ON CONFLICT (student_id) 
                        DO UPDATE SET krs_status = 'AKTIF'
                    """, (student_id,))
                    conn.commit()
                    cur.close()
                    conn.close()
    except Exception as e:
        print(f" [Kafka Error]: {e}")

if __name__ == '__main__':
    mode = '1'
    if len(sys.argv) > 2 and sys.argv[1] == '--mode':
        mode = sys.argv[2]
    
    if mode == '2':
        print("[+] Menjalankan Mode Consumer Kafka (Outbox Pattern)")
        threading.Thread(target=start_kafka_consumer, daemon=True).start()
    else:
        print("[+] Menjalankan Mode Dual Write (Hanya HTTP API)")
        
    app.run(port=5002, debug=False, use_reloader=False)