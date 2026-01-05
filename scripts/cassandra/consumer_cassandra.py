#!/usr/bin/env python3
import json
import os
import time
import sys
from datetime import datetime
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement

# --- CONFIGURATION DU BATCH ---
COMMIT_BATCH_SIZE = 100 

def connect_cassandra():
    """Etablit la connexion au cluster Cassandra avec retries."""
    hosts = os.getenv("CASSANDRA_HOSTS", "localhost").split(",")
    port = int(os.getenv("CASSANDRA_PORT", 9042))
    
    print(f"Tentative de connexion a Cassandra sur {hosts}:{port}...")
    
    for i in range(30):
        try:
            cluster = Cluster(contact_points=hosts, port=port, protocol_version=4)
            session = cluster.connect()
            session.execute("""
                CREATE KEYSPACE IF NOT EXISTS taxi_data 
                WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}
            """)
            session.set_keyspace('taxi_data')
            print("Connecte a Cassandra !")
            return session
        except Exception as e:
            print(f"Cassandra n'est pas encore pret (Essai {i+1}/30): {e}")
            time.sleep(5)
    raise Exception("Impossible de se connecter a Cassandra apres 30 tentatives")

def create_kafka_consumer():
    """Cree le consumer Kafka en mode MANUEL avec TIMEOUTS ETENDUS."""
    topic = os.getenv("KAFKA_TOPIC", "taxi.raw")
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
    
    print(f"Connexion a Kafka ({brokers}) sur le topic '{topic}'...")
    
    for i in range(30):
        try:
            # ICI: On utilise bien kafka-python, pas confluent_kafka
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=brokers,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                group_id='cassandra-consumer-group',
                enable_auto_commit=False,
                max_poll_records=100,
                max_poll_interval_ms=600000 
            )
            print("Connecte a Kafka (Mode Manual Commit + Stability Tuning) !")
            return consumer
        except Exception as e:
            print(f"Kafka n'est pas encore pret (Essai {i+1}/30)...")
            time.sleep(2)
    raise Exception("Impossible de se connecter a Kafka")

def get_month_bucket(dt_obj):
    return dt_obj.strftime('%Y-%m')

def create_schema(session):
    print("Verification du schema Cassandra...")
    session.execute("""
        CREATE TABLE IF NOT EXISTS taxi_trips (
            pickup_borough text,
            month_bucket text,
            pickup_datetime timestamp,
            trip_id bigint,
            pickup_longitude double,
            pickup_latitude double,
            dropoff_borough text,
            dropoff_longitude double,
            dropoff_latitude double,
            passenger_count int,
            trip_distance double,
            fare_amount double,
            PRIMARY KEY ((pickup_borough, month_bucket), pickup_datetime, trip_id)
        ) WITH CLUSTERING ORDER BY (pickup_datetime DESC)
    """)
    print("Table taxi_trips validee.")

def prepare_insert_statement(session):
    query = """
        INSERT INTO taxi_trips (
            pickup_borough, month_bucket, pickup_datetime, trip_id,
            pickup_longitude, pickup_latitude,
            dropoff_borough, dropoff_longitude, dropoff_latitude,
            passenger_count, trip_distance, fare_amount
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    return session.prepare(query)

def insert_into_cassandra(session, prepared_stmt, record):
    try:
        pickup_loc = record.get("pickup_location", {}) or {}
        dropoff_loc = record.get("dropoff_location", {}) or {}
        pickup_borough = pickup_loc.get("borough", "Unknown") or "Unknown"
        
        p_dt_str = record.get("pickup_datetime")
        if p_dt_str:
            p_dt = datetime.fromisoformat(p_dt_str.replace("Z", ""))
        else:
            p_dt = datetime.now()
            
        month_bucket = get_month_bucket(p_dt)

        session.execute(prepared_stmt, (
            pickup_borough, month_bucket, p_dt, record.get("trip_id"),
            pickup_loc.get("longitude"), pickup_loc.get("latitude"),
            dropoff_loc.get("borough"), dropoff_loc.get("longitude"), dropoff_loc.get("latitude"),
            record.get("passenger_count"), record.get("trip_distance"), record.get("fare_amount")
        ))
        return True
    except Exception as e:
        print(f"Erreur insertion Cassandra: {e}")
        return False

def consume_and_write():
    session = connect_cassandra()
    create_schema(session)
    insert_stmt = prepare_insert_statement(session)
    consumer = create_kafka_consumer()
    
    print("Demarrage du streaming Kafka -> Cassandra (Mode Securise)...")
    
    msg_count_in_batch = 0
    total_processed = 0

    try:
        for msg in consumer:
            success = insert_into_cassandra(session, insert_stmt, msg.value)
            
            if success:
                msg_count_in_batch += 1
                total_processed += 1
                
                if msg_count_in_batch >= COMMIT_BATCH_SIZE:
                    consumer.commit()
                    msg_count_in_batch = 0
            
            if total_processed % 1000 == 0:
                 print(f"{total_processed} trajets securises dans Cassandra")

    except KeyboardInterrupt:
        print("Arret demande...")
    finally:
        try:
            consumer.commit()
            print("Dernier batch valide.")
        except:
            pass
        consumer.close()
        session.shutdown()

if __name__ == "__main__":
    sys.stdout.flush()
    consume_and_write()