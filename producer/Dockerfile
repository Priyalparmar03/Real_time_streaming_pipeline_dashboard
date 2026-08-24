FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer/ ./producer/
COPY common/ ./common/

# Package roots need __init__.py for the `producer.binance_ws_client` style
# imports used inside kafka_producer.py to resolve correctly.
RUN touch producer/__init__.py common/__init__.py 2>/dev/null || true

CMD ["python", "-m", "producer.kafka_producer"]
