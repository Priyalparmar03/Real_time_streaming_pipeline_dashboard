FROM python:3.11-slim

WORKDIR /app

COPY dashboard/requirements.txt ./dashboard/requirements.txt
RUN pip install --no-cache-dir -r dashboard/requirements.txt

COPY dashboard/ ./dashboard/

WORKDIR /app/dashboard
EXPOSE 5000

CMD ["python", "app.py"]
