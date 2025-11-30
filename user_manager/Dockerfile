
FROM python:3.11-slim
WORKDIR /app
COPY user_manager/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY user_manager/ .
# porta per Postman
EXPOSE 8080 
# porta gRPC 
EXPOSE 50051 

RUN chmod +x ./start.sh

CMD ["./start.sh"]