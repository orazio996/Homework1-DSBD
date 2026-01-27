#!/bin/bash

echo "Avvio data collector periodico..."
python -u collector.py &

echo "Avvio del Data Collector API Server sulla porta 8081..."
python -u rest_server.py &

wait