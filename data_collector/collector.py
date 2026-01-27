import time
import requests # type: ignore
import os
import json
import pybreaker  # type: ignore
from confluent_kafka import Producer # type: ignore
from pymongo import MongoClient # type: ignore
from pymongo.errors import BulkWriteError # type: ignore
from prometheus_client import start_http_server, Gauge, Counter

# opensky setup
COLLECT_INTERVAL = int(os.environ.get('COLLECT_INTERVAL')) 
INTERVAL = int(os.environ.get('INTERVAL')) 
OPENSKY_URL = os.environ.get('OPENSKY_URL')
FLIGHT_TYPES = ["arrival", "departure"]
CLIENT_ID = os.environ.get('OPENSKY_CLIENT_ID')
CLIENT_SECRET = os.environ.get('OPENSKY_CLIENT_SECRET')
AUTH_URL = os.environ.get('OPENSKY_AUTH_URL')

# Mongo Setup
MONGO_URI = os.environ.get('MONGO_URI')
client = MongoClient(MONGO_URI)
db = client['flightmonitoring']
interests_collection = db['interests']
flights_collection = db['flights']
flights_collection.create_index([("icao24", 1), ("firstSeen", 1)], unique=True)

# circuit breaker setup
api_breaker = pybreaker.CircuitBreaker(fail_max=3, reset_timeout=60)

# kafka setup
KAFKA_BROKER = os.environ.get('KAFKA_BROKER')
kafka_conf = {'bootstrap.servers': KAFKA_BROKER} 
producer = Producer(kafka_conf)

# prometheus setup
NODE_NAME = os.getenv('K8S_NODE_NAME', 'local-node')
SERVICE_NAME = 'data_collector'

COLLECTION_CYCLES = Counter(
    'flight_collection_cycles_total', 
    'Totale cicli di raccolta dati completati.',
    ['service', 'node']
)

COLLECTION_DURATION = Gauge(
    'flight_collection_duration_seconds', 
    'Tempo impiegato per l ultimo ciclo di raccolta.',
    ['service', 'node']
)

start_http_server(8000)

def get_access_token():
    if not CLIENT_ID or not CLIENT_SECRET:
        print("Nessun OpenSky ID/Secret.")
        return None

    try:
        payload = {
            'grant_type': 'client_credentials',
            'client_id': CLIENT_ID,
            'client_secret': CLIENT_SECRET
        }
        response = requests.post(AUTH_URL, data=payload, timeout=10)
        
        if response.status_code == 200:
            token = response.json().get('access_token')
            return token
        else:
            print(f"Errore ottenimento token: {response.status_code} - {response.text}")
            return None
    except Exception as e:
        print(f"Errore auth: {e}")
        return None

def fetch_and_store():
    print("Collecting flights data...")

    target_airports = interests_collection.distinct('airports.airport')

    end_time = int(time.time()) - 10
    begin_time = end_time - INTERVAL 

    token = get_access_token()
    headers = {}
    if token:
        headers['Authorization'] = f"Bearer {token}"

    for airport in target_airports:
        for flight_type in FLIGHT_TYPES:
            print(f"Recupero {flight_type}s per {airport}...")
            
            url = f"{OPENSKY_URL}/{flight_type}"
            params = {
                'airport': airport,
                'begin': begin_time,
                'end': end_time
            }

            try:
                response = api_breaker.call(requests.get, url, params=params, headers=headers, timeout=20)
                
                if response.status_code == 200:
                    flights = response.json()
                    
                    if flights:
                        inserted_count = 0
                        try:
                            print(f"Trovati {len(flights)} voli in {flight_type} per {airport}")
                            flights_collection.insert_many(flights, ordered=False)
                            inserted_count = len(flights)
                        except BulkWriteError as bwe:
                            inserted_count = bwe.details['nInserted']
                        print(f"Salvati {inserted_count} nuovi voli.")
                        
                        message = {
                            "airport": airport,
                            "flight_type": flight_type, # arrival o departure
                            "count": len(flights), 
                            "timestamp": end_time
                        }
                        
                        producer.produce('to-alert-system', value=json.dumps(message))
                        producer.flush() 
                        print(f"Messaggio Kafka inviato per {airport}")

                    else:
                        # se sono 0 voli notifico
                        print(f"Nessun volo in {flight_type} trovato per {airport}")
                        message = {"airport": airport, "flight_type": flight_type, "count": 0}
                        producer.produce('to-alert-system', value=json.dumps(message))
                        producer.flush()

                elif response.status_code == 404: # 404 come 0 voli e notifico
                    print(f"Nessun volo in {flight_type} trovato per {airport}")
                    message = {"airport": airport, "flight_type": flight_type, "count": 0}
                    producer.produce('to-alert-system', value=json.dumps(message))
                    producer.flush()
                else:
                    print(f"Errore API OpenSky per {airport}: {response.status_code}")
                    
            except pybreaker.CircuitBreakerError:
                print("CIRCUIT BREAKER APERTO: Chiamate verso OpenSky sospese temporaneamente.")
                break 

            except Exception as e:
                print(f"Eccezione generica durante il recupero per {airport}: {e}")

    print("Collecting done.")


if __name__ == '__main__':
    while True:
        start_time = time.time()    # per prometheus
        fetch_and_store()
        duration = time.time() - start_time
        COLLECTION_DURATION.labels(service=SERVICE_NAME, node=NODE_NAME).set(duration)
        COLLECTION_CYCLES.labels(service=SERVICE_NAME, node=NODE_NAME).inc()
        time.sleep(COLLECT_INTERVAL)