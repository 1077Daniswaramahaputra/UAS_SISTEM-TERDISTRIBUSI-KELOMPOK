import os
import time
import json
import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")

def connect_rabbitmq():
    retries = 5
    while retries > 0:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
            channel = connection.channel()
            channel.queue_declare(queue='notification_queue', durable=True)
            print("[Notification Service] Berhasil terhubung ke RabbitMQ.")
            return connection, channel
        except pika.exceptions.AMQPConnectionError as e:
            print(f"[Notification Service] Menunggu RabbitMQ... sisa percobaan: {retries-1}")
            retries -= 1
            time.sleep(5)
    raise Exception("Gagal terhubung ke RabbitMQ")

def callback(ch, method, properties, body):
    try:
        message = json.loads(body)
        appointment_id = message.get("appointment_id")
        patient_name = message.get("patient_name")
        patient_email = message.get("patient_email")
        patient_phone = message.get("patient_phone")
        doctor_name = message.get("doctor_name")
        appt_date = message.get("appointment_date")
        appt_time = message.get("appointment_time")
        
        print(f"\n[-] Memproses ID: {appointment_id}")
        print(f"    Target: {patient_name} | {patient_email} | {patient_phone}")
        
        # Simulasi delay pengiriman
        time.sleep(2) 
        
        print(f"    [EMAIL] Terkirim ke {patient_email}: 'Booking dg {doctor_name} pada {appt_date} jam {appt_time} terkonfirmasi.'")
        print(f"    [SMS] Terkirim ke {patient_phone}: 'Booking dg {doctor_name} pada {appt_date} jam {appt_time} terkonfirmasi.'")
        print(f"[v] Semua notifikasi berhasil dikirim.\n")
        
        ch.basic_ack(delivery_tag=method.delivery_tag)
        
    except Exception as e:
        print(f"[x] Error saat memproses pesan: {e}")

if __name__ == '__main__':
    print("Memulai Notification Service...")
    connection, channel = connect_rabbitmq()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue='notification_queue', on_message_callback=callback)
    print(' [*] Menunggu pesan notifikasi...')
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        connection.close()