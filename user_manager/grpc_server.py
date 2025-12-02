import grpc
import time
import os
import pymysql.cursors # type: ignore
from concurrent import futures

import grpc_interface.user_manager.user_manager_pb2 as user_pb2
import grpc_interface.user_manager.user_manager_pb2_grpc as user_pb2_grpc

DB_HOST = os.environ.get('DB_HOST')       
DB_PORT = int(os.environ.get('DB_PORT', 3306))
DB_USER = os.environ.get('DB_USER')
DB_PASS = os.environ.get('DB_PASS')
DB_NAME = os.environ.get('DB_NAME')
GRPC_PORT = os.environ.get('GRPC_PORT', '50051')

def get_db_connection():
    try:
        connection = pymysql.connect(
            host=DB_HOST, user=DB_USER, password=DB_PASS, database=DB_NAME, port=DB_PORT,
            cursorclass=pymysql.cursors.DictCursor
        )
        return connection
    except Exception as e:
        print(f"GRPC Error: Impossibile connettersi al DB: {e}") 
        return None

class UserCheckServicer(user_pb2_grpc.UserCheckServiceServicer):
    
    def CheckUserExists(self, request, context):
        
        email = request.email
        conn = get_db_connection()

        if conn is None:
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details('Database non raggiungibile.')
            return user_pb2.UserCheckResponse()

        exists = False

        try:
            with conn.cursor() as cursor:
                sql = "SELECT first_name FROM users WHERE email = %s"
                cursor.execute(sql, (email))
                user_record = cursor.fetchone()
                
                if user_record:
                    exists = True
        
        except Exception as e:
            print(f"GRPC: Errore di query durante la verifica utente: {e}")
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details('Errore interno del server durante la query.')
            return user_pb2.UserCheckResponse()
        
        finally:
            conn.close()

        return user_pb2.UserCheckResponse(
            exists=exists
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    
    # collega l' implementazione al server gRPC
    user_pb2_grpc.add_UserCheckServiceServicer_to_server(
        UserCheckServicer(), server)
    
    server_address = f'[::]:{GRPC_PORT}' # [::] equivalente di 0.0.0.0 
    server.add_insecure_port(server_address)
    
    print(f"GRPC Server in ascolto su {server_address}")
    server.start()
    
    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)


if __name__ == '__main__':
    serve()