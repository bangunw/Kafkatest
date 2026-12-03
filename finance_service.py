from flask import Flask, request, jsonify
import requests
import json
import logging

from config import db_connect

# Matikan log default flask agar terminal lebih rapi
log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)

app = Flask(__name__)

def get_db_connection():
    return db_connect('finance_db')

@app.route('/health', methods=['GET'])
def health():
    return jsonify({"status": "ok"}), 200

@app.route('/pay/dual-write', methods=['POST'])
def pay_dual_write():
    data = request.json
    student_id = data['student_id']
    amount = data['amount']

    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("INSERT INTO payments (student_id, amount) VALUES (%s, %s)", (student_id, amount))
        conn.commit()

        # Dual Write: Panggil API Sinkron (Timeout 2 detik, tanpa retry)
        response = requests.post('http://localhost:5002/academic/activate',
                                 json={'student_id': student_id}, timeout=2)
        if response.status_code == 200:
            return jsonify({"status": "Success"}), 200
        else:
            return jsonify({"status": "Partial Failure"}), 500
    except requests.exceptions.RequestException as e:
        return jsonify({"status": "Partial Failure (Data Loss)", "error": str(e)}), 500
    finally:
        cur.close()
        conn.close()

@app.route('/pay/outbox', methods=['POST'])
def pay_outbox():
    data = request.json
    student_id = data['student_id']
    amount = data['amount']

    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("BEGIN")
        cur.execute("INSERT INTO payments (student_id, amount) VALUES (%s, %s) RETURNING id", (student_id, amount))
        payment_id = cur.fetchone()[0]

        payload = json.dumps({"student_id": student_id, "status": "LUNAS"})
        cur.execute("INSERT INTO outbox (aggregate_type, aggregate_id, payload) VALUES (%s, %s, %s)",
                    ('Payment', payment_id, payload))
        conn.commit()
        return jsonify({"status": "Success"}), 200
    except Exception as e:
        conn.rollback()
        return jsonify({"status": "Failed", "error": str(e)}), 500
    finally:
        cur.close()
        conn.close()

if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5001, debug=False, threaded=True)
