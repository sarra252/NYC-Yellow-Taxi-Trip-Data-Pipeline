FROM python:3.11-slim

# Dépendances système indispensables
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    build-essential \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

#  Mettre pip à jour (OBLIGATOIRE)
RUN pip install --no-cache-dir --upgrade pip

WORKDIR /app

# Installer les libs Python (versions stables)
RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    pymongo==4.6.3

# Copier le consumer
COPY scripts/mongodb/consumer_mongodb.py .

CMD ["python", "consumer_mongodb.py"]
