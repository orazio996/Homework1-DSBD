import time
import requests # type: ignore
import os
from pymongo import MongoClient # type: ignore
from pymongo.errors import BulkWriteError # type: ignore

# opensky setup
COLLECT_INTERVAL = int(os.environ.get('COLLECT_INTERVAL')) 
INTERVAL = int(os.environ.get('INTERVAL')) 
OPENSKY_URL = os.environ.get('OPENSKY_URL')
FLIGHT_TYPES = ["arrival", "departure"]
CLIENT_ID = os.environ.get('OPENSKY_CLIENT_ID')
CLIENT_SECRET = os.environ.get('OPENSKY_CLIENT_SECRET')
AUTH_URL = os.environ.get('OPENSKY_AUTH_URL')

# Mongo Setup
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://root:qwerty1234@data_db_service:27017/')
client = MongoClient(MONGO_URI)
db = client['flightmonitoring']
interests_collection = db['interests']
flights_collection = db['flights']
flights_collection.create_index([("icao24", 1), ("lastSeen", 1)], unique=True)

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
 
    target_airports = interests_collection.distinct('airports')

    end_time = int(time.time()) - 10
    begin_time = end_time - INTERVAL # 24h vedi .env

    token = get_access_token()

    headers = {}
    if token:
        headers['Authorization'] = f"Bearer {token}"

    for flight_type in FLIGHT_TYPES:
        for airport in target_airports:
            print(f"Recupero {flight_type}s per {airport}...")
            url = f"{OPENSKY_URL}/{flight_type}"
            params = {
                'airport': airport,
                'begin': begin_time,
                'end': end_time
            }
            try:
                response = requests.get(url, params=params, headers=headers, timeout=10)
                
                if response.status_code == 200:
                    flights = response.json()
                    if flights:
                        try:
                            flights_collection.insert_many(flights, ordered=False)
                            print(f"Trovati {len(flights)} voli in {flight_type} per {airport}")
                        except BulkWriteError as bwe:
                            inserted_count = bwe.details['nInserted']
                            print(f"Salvati {inserted_count} nuovi voli.")
                    else:
                        print(f"Nessun volo in {flight_type} trovato per {airport}")
                else:
                    print(f"Errore API OpenSky per {airport}: {response.status_code}")
                    
            except Exception as e:
                print(f"Eccezione durante il recupero per {airport}: {e}")

    print("Collecting done.")

if __name__ == '__main__':
    while True:
        fetch_and_store()
        time.sleep(COLLECT_INTERVAL)