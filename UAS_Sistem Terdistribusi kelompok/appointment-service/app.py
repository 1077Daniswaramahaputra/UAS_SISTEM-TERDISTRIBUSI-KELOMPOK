import os
import time
import json
import threading
import pika
import psycopg2
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

# ==========================================
# KONFIGURASI ENVIRONMENT
# ==========================================
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_USER = os.getenv("POSTGRES_USER", "user")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "password")
DB_NAME = os.getenv("POSTGRES_DB", "doctor_appointment")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")

NODE_ID = int(os.getenv("NODE_ID", 1))
NEXT_NODE_URL = os.getenv("NEXT_NODE_URL", "http://appointment-service-2:5000") 
is_leader = False
current_leader_id = None

# ==========================================
# INISIALISASI DATABASE
# ==========================================
def init_db():
    retries = 5
    while retries > 0:
        try:
            conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)
            cur = conn.cursor()
            cur.execute('''
                CREATE TABLE IF NOT EXISTS appointments (
                    id SERIAL PRIMARY KEY,
                    patient_name VARCHAR(100),
                    patient_email VARCHAR(100),
                    patient_phone VARCHAR(20),
                    patient_address TEXT,
                    doctor_name VARCHAR(100),
                    appointment_date VARCHAR(50),
                    appointment_time VARCHAR(50),
                    status VARCHAR(20) DEFAULT 'Booked'
                )
            ''')
            conn.commit()
            cur.close()
            conn.close()
            print(f"[Node {NODE_ID}] Database berhasil diinisialisasi.")
            break
        except Exception as e:
            print(f"[Node {NODE_ID}] Menunggu Database siap... Error: {e}")
            retries -= 1
            time.sleep(5)

# ==========================================
# RABBITMQ PUBLISHER
# ==========================================
def publish_notification(message):
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
        channel = connection.channel()
        channel.queue_declare(queue='notification_queue', durable=True)
        channel.basic_publish(
            exchange='', routing_key='notification_queue',
            body=json.dumps(message), properties=pika.BasicProperties(delivery_mode=2)
        )
        connection.close()
    except Exception as e:
        print(f"[Node {NODE_ID}] Gagal mengirim pesan ke RabbitMQ: {e}")

# ==========================================
# REST API ENDPOINTS (CRUD)
# ==========================================
@app.route('/api/book', methods=['POST'])
def book_appointment():
    data = request.json
    patient_name = data.get('patient_name')
    patient_email = data.get('patient_email')
    patient_phone = data.get('patient_phone')
    patient_address = data.get('patient_address')
    doctor_name = data.get('doctor_name')
    appointment_date = data.get('appointment_date')
    appointment_time = data.get('appointment_time')

    conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)
    cur = conn.cursor()
    cur.execute(
        """INSERT INTO appointments (patient_name, patient_email, patient_phone, patient_address, doctor_name, appointment_date, appointment_time) 
        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id""",
        (patient_name, patient_email, patient_phone, patient_address, doctor_name, appointment_date, appointment_time)
    )
    appointment_id = cur.fetchone()[0]
    conn.commit()
    cur.close()
    conn.close()

    publish_notification({
        "appointment_id": appointment_id, "patient_name": patient_name,
        "patient_email": patient_email, "patient_phone": patient_phone,
        "doctor_name": doctor_name, "appointment_date": appointment_date,
        "appointment_time": appointment_time, "status": "Notification Pending"
    })

    return jsonify({"message": "Appointment berhasil dibooking", "handled_by_node": NODE_ID}), 201

@app.route('/api/appointments', methods=['GET'])
def get_appointments():
    conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)
    cur = conn.cursor()
    cur.execute("SELECT * FROM appointments ORDER BY id ASC")
    rows = cur.fetchall()
    cur.close()
    conn.close()

    appointments = []
    for row in rows:
        appointments.append({
            "id": row[0], "patient_name": row[1], "patient_email": row[2], 
            "patient_phone": row[3], "patient_address": row[4],
            "doctor_name": row[5], "appointment_date": row[6], 
            "appointment_time": row[7], "status": row[8]
        })
    return jsonify(appointments), 200

# ENDPOINT BARU: UPDATE DATA (PUT)
@app.route('/api/appointments/<int:id>', methods=['PUT'])
def update_appointment(id):
    data = request.json
    conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)
    cur = conn.cursor()
    cur.execute("""
        UPDATE appointments 
        SET patient_name=%s, patient_email=%s, patient_phone=%s, patient_address=%s, 
            doctor_name=%s, appointment_date=%s, appointment_time=%s
        WHERE id=%s
    """, (
        data.get('patient_name'), data.get('patient_email'), data.get('patient_phone'), 
        data.get('patient_address'), data.get('doctor_name'), data.get('appointment_date'), 
        data.get('appointment_time'), id
    ))
    conn.commit()
    cur.close()
    conn.close()
    return jsonify({"message": f"Data ID {id} berhasil diupdate", "handled_by_node": NODE_ID}), 200

# ENDPOINT BARU: DELETE DATA (DELETE)
@app.route('/api/appointments/<int:id>', methods=['DELETE'])
def delete_appointment(id):
    conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)
    cur = conn.cursor()
    cur.execute("DELETE FROM appointments WHERE id=%s", (id,))
    conn.commit()
    cur.close()
    conn.close()
    return jsonify({"message": f"Data ID {id} berhasil dihapus", "handled_by_node": NODE_ID}), 200

# ==========================================
# ALGORITMA LEADER ELECTION
# ==========================================
@app.route('/election', methods=['POST'])
def receive_election():
    data = request.json
    incoming_id = data.get('id')
    if incoming_id > NODE_ID: forward_message('/election', {"id": incoming_id})
    elif incoming_id < NODE_ID: forward_message('/election', {"id": NODE_ID})
    elif incoming_id == NODE_ID:
        global is_leader, current_leader_id
        is_leader = True
        current_leader_id = NODE_ID
        forward_message('/coordinator', {"leader_id": NODE_ID})
    return jsonify({"status": "Election diproses"}), 200

@app.route('/coordinator', methods=['POST'])
def receive_coordinator():
    global is_leader, current_leader_id
    data = request.json
    leader_id = data.get('leader_id')
    if leader_id != NODE_ID:
        is_leader = False
        current_leader_id = leader_id
        forward_message('/coordinator', {"leader_id": leader_id})
    return jsonify({"status": "Coordinator diterima"}), 200

def forward_message(endpoint, payload):
    try:
        requests.post(f"{NEXT_NODE_URL}{endpoint}", json=payload, timeout=2)
    except requests.exceptions.RequestException: pass

def start_election():
    forward_message('/election', {"id": NODE_ID})

if __name__ == '__main__':
    init_db()
    threading.Timer(5.0, start_election).start()
    app.run(host='0.0.0.0', port=5000)