import json
import time
import os
from confluent_kafka import Consumer, Producer # type: ignore
from pymongo import MongoClient # type: ignore
from prometheus_client import start_http_server, Counter, Gauge

NODE_NAME = os.getenv('K8S_NODE_NAME', 'local-node')
SERVICE_NAME = 'alert_system'
total_count = 0

ALERTS_GENERATED = Counter(
    'alerts_generated_total',
    'Numero totale di allarmi generati',
    ['service', 'node', 'type'] # HIGH o LOW
)

FLIGHTS_DETECTED = Gauge(
    'flights_detected_count',
    'Numero di voli rilevati per uno specifico aeroporto',
    ['service', 'node', 'airport_code'] # una gauge per aeroporto
)

start_http_server(8000)

# kafka setup
KAFKA_BROKER = os.getenv('KAFKA_BROKER')
MONGO_URI = os.getenv('MONGO_URI')
TOPIC_IN = 'to-alert-system' 
TOPIC_OUT = 'to-notifier'    

print("Alert System in avvio... attesa servizi...")
time.sleep(15) 

# mongo 
client = MongoClient(MONGO_URI)
db = client['flightmonitoring']
interests_collection = db['interests']


consumer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'alert_system_group',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_conf)
consumer.subscribe([TOPIC_IN])

producer_conf = {'bootstrap.servers': KAFKA_BROKER}
producer = Producer(producer_conf)

print(f"Alert System avviato. In ascolto su '{TOPIC_IN}'...")

# check thresholds

def check_thresholds(airport_code, current_count, flight_type):
    print(f"--- CONTROLLO SOGLIE PER {airport_code} (Voli: {current_count}) ---")
    
    query = {"airports.airport": airport_code}
    interested_users = list(interests_collection.find(query))

    print(f"Utenti trovati nel DB interessati a {airport_code}: {len(interested_users)}")

    for user in interested_users:
        email = user.get('email')
        user_airports = user.get('airports', [])
        
        target_settings = None
        for item in user_airports:
            if isinstance(item, dict) and item.get('airport') == airport_code:
                target_settings = item
                break
        
        if not target_settings:
            continue

        high_val = target_settings.get('high_value')
        low_val = target_settings.get('low_value')

        print(f"  -> Soglie Utente: High={high_val}, Low={low_val}. Voli Attuali={current_count}")
        
        alert_type = None

        if high_val is not None and current_count > float(high_val):
            alert_type = "HIGH_VALUE_EXCEEDED"

        elif low_val is not None and current_count < float(low_val):
            alert_type = "LOW_VALUE_EXCEEDED"

        if alert_type:
            alert_message = {
                "email": email,
                "airport": airport_code,
                "flight_type": flight_type,
                "current_count": current_count,
                "threshold_broken": alert_type,
                "limit_value": high_val if "HIGH" in alert_type else low_val
            }
 
            producer.produce(TOPIC_OUT, value=json.dumps(alert_message))
            producer.flush()
            print(f"ALLARME GENERATO per {email}: {alert_type} su {airport_code} (Voli: {current_count})")

            ALERTS_GENERATED.labels(
                service=SERVICE_NAME, 
                node=NODE_NAME, 
                type=alert_type
            ).inc()

# loop principale
try:
    while True:
        msg = consumer.poll(1.0) 

        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        try:
            data = json.loads(msg.value().decode('utf-8'))
            airport = data.get('airport')
            count = data.get('count')
            total_count += count
            f_type = data.get('flight_type')
            print(f"Ricevuto update per {airport}: {count} voli in {f_type}")

            if (f_type == 'departure'):
                FLIGHTS_DETECTED.labels(
                    service=SERVICE_NAME, 
                    node=NODE_NAME, 
                    airport_code=airport
                ).set(total_count)
                total_count = 0
            
            check_thresholds(airport, count, f_type)

        except Exception as e:
            print(f"Errore processamento messaggio: {e}")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()