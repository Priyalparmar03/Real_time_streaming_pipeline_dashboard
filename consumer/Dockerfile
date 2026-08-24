FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer/ ./consumer/
COPY common/ ./common/
COPY ml/ ./ml/

RUN touch consumer/__init__.py common/__init__.py ml/__init__.py 2>/dev/null || true

CMD ["python", "-m", "consumer.stream_processor"]
