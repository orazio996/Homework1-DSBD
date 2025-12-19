import os
import time
from flask import Flask, request, jsonify # type: ignore
from pymongo import MongoClient # type: ignore
import grpc
import sys
sys.path.append(os.path.dirname(os.path.abspath(__file__)) + "/..") 

import grpc_interface.user_manager.user_manager_pb2 as user_pb2
import grpc_interface.user_manager.user_manager_pb2_grpc as user_pb2_grpc

app = Flask(__name__)

# Configurazione Mongo
MONGO_URI = os.environ.get('MONGO_URI', 'mongodb://root:qwerty1234@data_db_service:27017/')
client = MongoClient(MONGO_URI)
db = client['flightmonitoring']
interests_collection = db['interests']
flights_collection = db['flights']

# Configurazione gRPC
USER_MANAGER_HOST = 'user_manager'
USER_MANAGER_PORT = '50051'

def user_exists(email):
    try:
        channel = grpc.insecure_channel(f'{USER_MANAGER_HOST}:{USER_MANAGER_PORT}')
        temp = user_pb2_grpc.UserCheckServiceStub(channel)
        response = temp.CheckUserExists(user_pb2.UserCheckRequest(email=email))
        return response.exists
    except grpc.RpcError as e:
        print(f"Errore gRPC: {e}")
        return False

@app.route('/add_interests', methods=['POST'])
def add_interests():
    data = request.json
    email = data.get('email')
    airports = data.get('airports') 

    if not email or not airports:
        return jsonify({"error": "Dati mancanti"}), 400

    if not user_exists(email):
        return jsonify({"error": "Utente non registrato nel sistema"}), 404
    
    high_value = data.get('high_value')
    low_value = data.get('low_value')

    if high_value is not None and low_value is not None:
        try:
            if float(high_value) <= float(low_value):
                return jsonify({"error": "High-value deve essere maggiore di Low-value"}), 400
        except ValueError:
             return jsonify({"error": "I valori di soglia devono essere numerici"}), 400
    
    if isinstance(airports, str):
        airports_list = [airports]
    elif isinstance(airports, list):
        airports_list = airports
    else:
        return jsonify({"error": "Formato aeroporti non valido"}), 400

    objs_list = []
    
    for code in airports_list:
        airport_obj = {
            "airport": code,  
            "high_value": float(high_value) if high_value is not None else None,
            "low_value": float(low_value) if low_value is not None else None
        }
        objs_list.append(airport_obj)

    codes_only = [obj['airport'] for obj in objs_list]

    # tolgo i vecchi oggetti
    interests_collection.update_one(
        {'email': email},
        {'$pull': {'airports': {'airport': {'$in': codes_only}}}}
    )

    # inserisco i nuovi aggiornati
    interests_collection.update_one(
        {'email': email},
        {'$addToSet': {'airports': {'$each': objs_list}}}, 
        upsert=True
    )

    return jsonify({"message": f"Aeroporti aggiunti agli interessi"}), 200

@app.route('/get_flights', methods=['GET'])
def get_flights():

    airport_filter = request.args.get('airport')
    limit_filter = int(request.args.get('limit', 50)) # Default 50 risultati
    type_filter = request.args.get('type') # 'arrival' o 'departure'

    query = {}
    
    if airport_filter:
        query['$or'] = [
            {'estDepartureAirport': airport_filter},
            {'estArrivalAirport': airport_filter}
        ]
    
    if type_filter:
        if type_filter == 'departure':
            if airport_filter:
                query = {'estDepartureAirport': airport_filter}
            else:
                query['estDepartureAirport'] = {'$ne': None} 
        elif type_filter == 'arrival':
            if airport_filter:
                query = {'estArrivalAirport': airport_filter}
            else:
                query['estArrivalAirport'] = {'$ne': None}

    try:
        cursor = flights_collection.find(query).sort('lastSeen', -1).limit(limit_filter)
        results = list(cursor)
        for doc in results:
            doc['_id'] = str(doc['_id'])

        return jsonify({
            "count": len(results),
            "filters": {
                "airport": airport_filter,
                "limit": limit_filter,
                "type": type_filter
            },
            "data": results
        }), 200

    except Exception as e:
        print(f"Errore durante il recupero voli: {e}")
        return jsonify({"error": "Errore interno nel recupero dei dati"}), 500

@app.route('/last_flight', methods=['GET'])
def last_flight():
    airport_code = request.args.get('airport')
    if not airport_code:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    try:
        last_dep_cursor = flights_collection.find(
            {'estDepartureAirport': airport_code}
        ).sort('lastSeen', -1).limit(1)
        
        last_arr_cursor = flights_collection.find(
            {'estArrivalAirport': airport_code}
        ).sort('lastSeen', -1).limit(1)

        def clean_doc(cursor):
            doc_list = list(cursor)
            if doc_list:
                doc = doc_list[0]
                doc['_id'] = str(doc['_id'])
                return doc
            return None

        return jsonify({
            "airport": airport_code,
            "last_departure": clean_doc(last_dep_cursor),
            "last_arrival": clean_doc(last_arr_cursor)
        }), 200

    except Exception as e:
        print(f"Errore recupero ultimi voli: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/average_flights', methods=['GET'])
def average_flights():
    airport_code = request.args.get('airport')
    try:
        days = int(request.args.get('days', 7))
    except ValueError:
        return jsonify({"error": "Il parametro 'days' deve essere un numero"}), 400

    if not airport_code:
        return jsonify({"error": "Parametro 'airport' mancante"}), 400

    start_timestamp = int(time.time()) - (days * 86400)

    def calculate_average(field_name):
        pipeline = [
            {
                "$match": {
                    field_name: airport_code,
                    "lastSeen": {"$gte": start_timestamp}
                }
            },
            {
                "$project": {
                    "date_string": {
                        "$dateToString": {
                            "format": "%Y-%m-%d", 
                            "date": {"$toDate": {"$multiply": ["$lastSeen", 1000]}} # Moltiplica per 1000 perché Mongo vuole ms
                        }
                    }
                }
            },
            {
                "$group": {
                    "_id": "$date_string",
                    "daily_count": {"$sum": 1}
                }
            },
            {
                "$group": {
                    "_id": None,
                    "average_flights": {"$avg": "$daily_count"}
                }
            }
        ]

        result = list(flights_collection.aggregate(pipeline))
        if result:
            return round(result[0]['average_flights'], 2)
        return 0.0

    try:
        avg_departures = calculate_average("estDepartureAirport")
        avg_arrivals = calculate_average("estArrivalAirport")

        return jsonify({
            "airport": airport_code,
            "analysis_period_days": days,
            "average_daily_departures": avg_departures,
            "average_daily_arrivals": avg_arrivals
        }), 200

    except Exception as e:
        print(f"Errore calcolo media: {e}")
        return jsonify({"error": f"Errore interno: {str(e)}"}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8081)