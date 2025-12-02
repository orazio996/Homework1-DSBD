#!/bin/bash

echo "Avvio del Server REST (Flask) sulla porta 8080..."
python -u rest_server.py &

echo "Avvio del Server gRPC sulla porta 50051..."
python -u grpc_server.py &

wait