FROM python:3.11-slim

# Installer les dépendances système nécessaires
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    python3-dev \
    libsnappy-dev \
    gcc \
    librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copier requirements au bon endroit
COPY scripts/cassandra/requirements.txt ./requirements.txt

# Installer les librairies Python
RUN pip install --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copier le code du consumer
COPY scripts/cassandra/consumer_cassandra.py .

# Assurer que les variables sont visibles
ENV PYTHONUNBUFFERED=1

# Lancer le consumer
CMD ["python", "consumer_cassandra.py"]
