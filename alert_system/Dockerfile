FROM python:3.9-slim

WORKDIR /app

COPY alert_system/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY alert_system/ .

CMD ["python", "-u", "main.py"]