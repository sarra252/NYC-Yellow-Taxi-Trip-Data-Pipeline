from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, SimpleStatement, BatchType
from cassandra import ConsistencyLevel
import csv
from datetime import datetime
import time
from cassandra import OperationTimedOut
import logging
import time
from collections import defaultdict

total_events = 0
written_events = 0
per_partition_count = defaultdict(int)
latencies = []

logger = logging.getLogger()
CSV_FILE = "/data/taxi_trips.csv"
cluster = Cluster(['cassandra1'], port=9042)
session = cluster.connect()
session.set_keyspace('bdabd')

passenger_set = set()

with open(CSV_FILE, newline='') as csvfile:
    reader = csv.DictReader(csvfile)
    for row in reader:
        if row.get('passenger_count'):
            passenger_set.add(int(float(row['passenger_count'])))

stmt_insert = SimpleStatement(
    "INSERT INTO bdabd.passenger_counts (idp, passenger_count) VALUES (%s, %s)",
    consistency_level=1
)

current_id = 0
for p in sorted(passenger_set):
    session.execute(stmt_insert, (current_id, p), timeout=200)
    current_id += 1

print(f"Stored passenger counts: {sorted(passenger_set)}")
