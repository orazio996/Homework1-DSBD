FROM python:3.9-slim

WORKDIR /app
COPY alert_notifier/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY alert_notifier/ .
CMD ["python", "-u", "main.py"]