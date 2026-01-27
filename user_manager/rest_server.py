import os
from flask import Flask, request, jsonify # type: ignore
import pymysql.cursors # type: ignore
import datetime

app = Flask(__name__)

DB_HOST = os.environ.get('DB_HOST')     # user_db_service
DB_PORT = int(os.environ.get('DB_PORT', 3306))
DB_USER = os.environ.get('DB_USER')
DB_PASS = os.environ.get('DB_PASS')
DB_NAME = os.environ.get('DB_NAME')
RETENTION_TIME = int(os.environ.get('RETENTION_TIME'))

def get_db_connection():
    try:
        print(f"host {DB_HOST}")
        print(f"USER {DB_USER}")
        print(f"PASS {DB_PASS}")
        print(f"DB_NAME {DB_NAME}")
        print(f"DB_PORT {DB_PORT}")
        connection = pymysql.connect(
            host=DB_HOST,
            user=DB_USER,
            password=DB_PASS,
            database=DB_NAME,
            port=DB_PORT,
            cursorclass=pymysql.cursors.DictCursor
        )
        return connection
    except Exception as e:
        print(f"Errore di connessione al database: {e}")
        return None

""" Controlla se l'ID di richiesta è già stato elaborato.
Se non esiste, lo registra. Ritorna True se è un duplicato, False se è nuovo."""
def req_check(conn, request_id, operation_type):

    with conn.cursor() as cursor:
        
        cursor.execute("SELECT req_id FROM requests WHERE req_id = %s", (request_id,))
        if cursor.fetchone():
            return True 
        
        exp_date = datetime.datetime.now() + datetime.timedelta(days=RETENTION_TIME)
        
        cursor.execute(
            "INSERT INTO requests (req_id, req_type, expires_at) VALUES (%s, %s, %s)",
            (request_id, operation_type, exp_date)
        )
        return False 


# --- Registrazione Utente ---

@app.route('/register', methods=['POST'])
def register_user():
    data = request.json
    email = data.get('email')
    password = data.get('password')
    first_name = data.get('first_name')
    last_name = data.get('last_name')
    request_id = request.headers.get('X-Request-ID') 

    if not email or not password or not request_id:
        return jsonify({"error": "Dati mancanti (email, password, X-Request-ID)"}), 400 # Bad Request

    conn = get_db_connection()
    if conn is None:
        return jsonify({"error": "Errore di connessione al servizio DB"}), 503 # Service Unavailable

    try:
        if req_check(conn, request_id, 'USER_REGISTER'):
            return jsonify({
                "message": "Utente registrato con successo", "email": email}), 200 # OK
        
        with conn.cursor() as cursor:
            sql = "INSERT INTO users (email, password, first_name, last_name) VALUES (%s, %s, %s, %s)"
            cursor.execute(sql, (email, password, first_name, last_name))
        
        conn.commit()
        return jsonify({"message": "Utente registrato con successo", "email": email}), 201 # Created

    except pymysql.err.IntegrityError:
        conn.rollback()
        return jsonify({"error": "L'utente con questa email è già registrato"}), 409 # Conflict
    
    except Exception as e:
        conn.rollback()
        print(f"Errore durante la registrazione: {e}")
        return jsonify({"error": f"Errore interno del server: {e}"}), 500 # Internal server error
    
    finally:
        conn.close()


# --- Cancellazione Utente ---

@app.route('/delete', methods=['DELETE'])
def delete_user():
    data = request.json
    email = data.get('email')
    password = data.get('password')
    request_id = request.headers.get('X-Request-ID')

    if not email or not request_id or not password:
        return jsonify({"error": "Email, Password o X-Request-ID mancanti"}), 400

    conn = get_db_connection()
    if conn is None:
        return jsonify({"error": "Errore di connessione al servizio DB"}), 503

    try:
        if req_check(conn, request_id, 'USER_DELETE'):
            return jsonify({
                "message": "Utente cancellato con successo", "email": email}), 200

        with conn.cursor() as cursor:
            sql = "SELECT password FROM users WHERE email = %s"
            res_count = cursor.execute(sql, (email,))
            res = cursor.fetchone() 
            if res_count == 0: 
                conn.rollback()
                return jsonify({"message": "Utente non trovato, nessuna cancellazione effettuata"}), 404 # Not Found
            elif res['password'] != password:
                conn.rollback()
                return jsonify({"message": "Password errata, nessuna cancellazione effettuata"}), 401 # Unauthorized
            
            sql = "DELETE FROM users WHERE email = %s"
            cursor.execute(sql, (email,))
            conn.commit()
        return jsonify({"message": "Utente cancellato con successo", "email": email}), 200 # OK
        
    except Exception as e:
        conn.rollback()
        print(f"Errore durante la cancellazione: {e}")
        return jsonify({"error": f"Errore interno del server: {e}"}), 500
        
    finally:
        conn.close()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=True)

    