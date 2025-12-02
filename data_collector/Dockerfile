
FROM python:3.11-slim

WORKDIR /app
COPY data_collector/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY data_collector/ .
RUN chmod +x ./start.sh

EXPOSE 8081
EXPOSE 50051 

CMD ["./start.sh"]