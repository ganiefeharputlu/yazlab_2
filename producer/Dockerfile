# Producer: SUMO'yu TraCI ile yürütür, şerit verisini Kafka'ya gönderir,
# adaptif modda karar servisinin kararlarını SUMO'da uygular.
# Derleme bağlamı repo köküdür (sumo/ klasörü de gerekiyor).
FROM python:3.12-slim

# SUMO arayüzsüz çalışsa da bu sistem kütüphanelerine bağlı
RUN apt-get update && apt-get install -y --no-install-recommends \
        libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

# SUMO pip paketinden gelir; sürüm yerel kurulumla aynı.
# sumo-data da sabitlenir: 1.29.0.1 sürümü 1.29.0 ile uyumsuz (paylaşılan kütüphane adı farklı)
RUN pip install --no-cache-dir eclipse-sumo==1.29.0 sumo-data==1.29.0

WORKDIR /app
COPY producer/requirements.txt producer/requirements.txt
RUN pip install --no-cache-dir -r producer/requirements.txt

COPY sumo/ sumo/
COPY producer/ producer/

ENV PYTHONUNBUFFERED=1
WORKDIR /app/producer
CMD ["python", "producer.py"]
