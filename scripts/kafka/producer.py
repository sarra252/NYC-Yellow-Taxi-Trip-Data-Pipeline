#!/usr/bin/env python3
"""
Kafka Producer - Simulation streaming temps réel NYC Taxi
Version avec confluent-kafka
"""

import json
import time
import os
import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv
from pathlib import Path

load_dotenv()

def delivery_report(err, msg):
    """Callback de livraison (optionnel, pour debug)."""
    if err is not None:
        print(f"Erreur d'envoi: {err}")

def create_producer():
    """Créer le producer Kafka (confluent-kafka)."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "enable.idempotence": True,
        "linger.ms": 5,
        "batch.num.messages": 1000,
    }
    return Producer(conf)

def wait_for_kafka(producer, max_retries=30):
    """Attend que Kafka soit disponible."""
    print("Attente de la disponibilité de Kafka...")
    for i in range(max_retries):
        try:
            # Teste la connexion
            metadata = producer.list_topics(timeout=2)
            print(f"✅ Kafka est prêt ! ({len(metadata.topics)} topics trouvés)")
            return True
        except Exception as e:
            print(f"Tentative {i+1}/{max_retries} - Kafka pas encore prêt...")
            time.sleep(2)
    
    print("❌ Impossible de se connecter à Kafka après plusieurs tentatives")
    return False

def stream_data(producer, df, topic, delay_ms=100):
    """
    Envoie les événements vers Kafka en simulation streaming.
    
    Args:
        producer: instance confluent_kafka.Producer
        df: DataFrame enrichi
        topic: nom du topic Kafka
        delay_ms: délai entre messages (ms)
    """
    print(f"Envoi des messages vers le topic '{topic}'...")
    
    for idx, row in df.iterrows():
        message = {
            "trip_id": int(row["trip_id"]),
            "pickup_datetime": row["pickup_datetime"].isoformat() if pd.notna(row["pickup_datetime"]) else None,
            "pickup_location": {
                "longitude": float(row["pickup_lon"]) if pd.notna(row["pickup_lon"]) else None,
                "latitude": float(row["pickup_lat"]) if pd.notna(row["pickup_lat"]) else None,
                "borough": row["pickup_borough"] if pd.notna(row["pickup_borough"]) else None,
            },
            "dropoff_location": {
                "longitude": float(row["dropoff_lon"]) if pd.notna(row["dropoff_lon"]) else None,
                "latitude": float(row["dropoff_lat"]) if pd.notna(row["dropoff_lat"]) else None,
                "borough": row["dropoff_borough"] if pd.notna(row["dropoff_borough"]) else None,
            },
            "passenger_count": int(row["passenger_count"]) if pd.notna(row["passenger_count"]) else 0,
            "trip_distance": float(row["trip_distance"]) if pd.notna(row["trip_distance"]) else 0.0,
            "fare_amount": float(row["fare_amount"]) if pd.notna(row["fare_amount"]) else 0.0,
        }
        
        # Utilisation de trip_id pour un partitionnement équilibré
        
        key = str(row["trip_id"]) if pd.notna(row["trip_id"]) else str(idx)
        
        producer.produce(
            topic=topic,
            key=key,
            value=json.dumps(message, default=str),
            callback=delivery_report,
        )
        
        if (idx + 1) % 1000 == 0:
            print(f"{idx + 1} événements envoyés")
            producer.flush(1)
        
        time.sleep(delay_ms / 1000.0)
    
    producer.flush()
    print(f"Streaming terminé : {len(df)} événements envoyés")

if __name__ == "__main__":
    PROCESSED_PATH = Path(os.getenv("PROCESSED_PATH", "./data/processed/"))
    TOPIC = os.getenv("KAFKA_TOPIC", "taxi.raw")
    DELAY = int(os.getenv("PRODUCER_DELAY_MS", "100"))
    
    dataset_file = PROCESSED_PATH / "taxi_trips_enriched.parquet"
    
    print("Chargement du dataset enrichi...")
    df = pd.read_parquet(dataset_file)
    
    print("Connexion à Kafka (confluent-kafka)...")
    producer = create_producer()
    
    # Attendre que Kafka soit prêt
    if not wait_for_kafka(producer):
        exit(1)
    
    try:
        stream_data(producer, df, TOPIC, DELAY)
    finally:
        producer.flush()
