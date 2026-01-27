import json
import time
import os
import smtplib
from confluent_kafka import Consumer # type: ignore

# kafka setup
KAFKA_BROKER = os.getenv('KAFKA_BROKER')
TOPIC_IN = 'to-notifier'

print("Notifier System in avvio... attesa Kafka...")
time.sleep(20) 

consumer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'notifier_group',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC_IN])

# mail setup

TRUE_MAIL = os.environ.get('TRUE_MAIL')
SMTP_MAIL = os.environ.get('SMTP_MAIL')
SMTP_PASSWORD = os.environ.get('SMTP_PASSWORD')

# send email
def send_email(email_data):
    to_email = email_data.get('email')
    airport = email_data.get('airport')
    f_type = email_data.get('flight_type')
    condition = email_data.get('threshold_broken')
    current_count = email_data.get('current_count')
    limit = email_data.get('limit_value')

    subject = f"ALLERTA VOLI: {airport}"
    
    if "HIGH" in condition:
        body_msg = f"Attenzione! Il traffico in {f_type} a {airport} è ALTISSIMO.\nVoli rilevati: {current_count} (Soglia impostata: {limit})"
    else:
        body_msg = f"Attenzione! Il traffico in {f_type} a {airport} è TROPPO BASSO.\nVoli rilevati: {current_count} (Soglia impostata: {limit})"


    if(TRUE_MAIL):
        try:
            message = f"Subject: {subject}\n\n{body_msg}"
            
            server = smtplib.SMTP('smtp.gmail.com', 587)
            server.starttls()
            
            server.login(SMTP_MAIL, SMTP_PASSWORD)
            
            server.sendmail(SMTP_MAIL, to_email, message.encode('utf-8'))
            
            server.quit()
            print(f"✅ EMAIL INVIATA a {to_email}")
        except Exception as e:
            print(f"❌ ERRORE INVIO SMTP: {e}")
    else:
        # Simulazione invio mail
        print("\n" + "="*50)
        print(f"📧 EMAIL INVIATA CON SUCCESSO")
        print(f"TO:      {to_email}")
        print(f"SUBJECT: {subject}")
        print(f"BODY:    {body_msg}")
        print("="*50 + "\n")

# loop principale
try:
    print(f"Notifier avviato. In ascolto su '{TOPIC_IN}'...")
    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        try:
            data = json.loads(msg.value().decode('utf-8'))
            send_email(data)
        except Exception as e:
            print(f"Errore processamento email: {e}")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()