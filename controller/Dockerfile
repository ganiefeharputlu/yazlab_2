# Karar servisi: Spark'ın pencere özetlerini okur, eşik kurallarına göre
# sinyal planı kararı verip Kafka'ya yazar.
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./

ENV PYTHONUNBUFFERED=1
CMD ["python", "service.py"]
