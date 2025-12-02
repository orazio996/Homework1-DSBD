#!/bin/bash

echo "Avvio data collector periodico..."
python -u collector.py &

echo "Avvio del Data Collector API Server sulla porta 5000..."
python -u rest_server.py &

wait