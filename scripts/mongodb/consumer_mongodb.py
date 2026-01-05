import json
import os
from datetime import datetime
from confluent_kafka import Consumer
from pymongo import MongoClient

# =========================
# PARAMÈTRES
# =========================
MAX_MESSAGES = 100_000

# =========================
# KAFKA CONFIG
# =========================
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "taxi.raw")
KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9094,kafka-3:9096"
)

conf = {
    "bootstrap.servers": KAFKA_SERVERS,
    "group.id": "mongodb-consumer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

consumer = Consumer(conf)
consumer.subscribe([KAFKA_TOPIC])

# =========================
# MONGODB CONFIG
# =========================
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongos:27017")
mongo = MongoClient(MONGO_URI)
collection = mongo["taxi_db"]["taxi_events"]

print("Kafka → MongoDB consumer démarré")
print(f"Ingestion limitée à {MAX_MESSAGES} messages")

# =========================
# CONSUMPTION LOOP
# =========================
count = 0

try:
    while count < MAX_MESSAGES:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("Kafka error:", msg.error())
            continue

        record = json.loads(msg.value().decode("utf-8"))

        doc = {
            "trip_id": record.get("trip_id"),
            "pickup_datetime": record.get("pickup_datetime"),
            "pickup_location": record.get("pickup_location"),
            "dropoff_location": record.get("dropoff_location"),
            "passenger_count": record.get("passenger_count"),
            "trip_distance": record.get("trip_distance"),
            "fare_amount": record.get("fare_amount"),
            "ingested_at": datetime.utcnow()
        }

        collection.insert_one(doc)
        count += 1

        if count % 10_000 == 0:
            print(f"{count} messages ingérés")

finally:
    print("Limite atteinte, arrêt du consumer…")
    consumer.commit()
    consumer.close()
    print("Consumer Kafka arrêté proprement")
