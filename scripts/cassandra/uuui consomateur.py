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

logger = logging.getLogger()
CSV_FILE = "/data/taxi_trips.csv"
cluster = Cluster(['cassandra1'], port=9042)
session = cluster.connect()
session.set_keyspace('bdabd')

skippedrows= 0
# borough_set = set() 
borough_mapping = {} 
# with open(CSV_FILE, newline='') as csvfile: 
#     reader = csv.DictReader(csvfile) 
#     for row in reader: 
#         pickup = row.get('pickup_borough') or 'Unknown' 
#         dropoff = row.get('dropoff_borough') or 'Unknown' 
#         borough_set.update([pickup.strip(), dropoff.strip()]) 
# stmt_insert = SimpleStatement( 
#     "INSERT INTO bdabd.borough (idb, borough) VALUES (%s, %s)", 
#     consistency_level=ConsistencyLevel.ONE, 
# )

# current_id = 0 
# for b in borough_set: 
#     session.execute(stmt_insert, (current_id, b), timeout=200)
#     current_id += 1

stmt_select = SimpleStatement(
    "SELECT idb, borough FROM bdabd.borough",
    consistency_level=ConsistencyLevel.ONE
)

rows = session.execute(stmt_select, timeout=200)
for r in rows:
    borough_mapping[r.borough] = r.idb

print(f"Borough mapping: {borough_mapping}", flush=True) 

# --- Step 2: Insert trips with correct borough IDs ---
start_time = time.time()
batch_size = 50
batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=ConsistencyLevel.ONE)
batch_count = 0

with open(CSV_FILE, newline='') as csvfile:
    reader = csv.DictReader(csvfile)
    for row in reader:
        try:
            event_start_ts = time.time()
            columns = []
            values = []

            # Trip ID
            columns.append('trip_id')
            values.append(int(row['trip_id']))

            # Pickup borough ID
            pickup_borough = (row.get('pickup_borough') or 'Unknown').strip()
            columns.append('pickup_borough_id')
            values.append(borough_mapping.get(pickup_borough, 0))
            per_partition_count[borough_mapping.get(pickup_borough, 0)] += 1

            # Dropoff borough ID
            dropoff_borough = (row.get('dropoff_borough') or 'Unknown').strip()
            columns.append('dropoff_borough_id')
            values.append(borough_mapping.get(dropoff_borough, 0))

            # Optional fields
            if row.get('pickup_datetime'):
                columns.append('pickup_datetime')
                values.append(row['pickup_datetime'])
            if row.get('pickup_lon'):
                columns.append('pickup_logi')
                values.append(row['pickup_lon'])
            if row.get('pickup_lat'):
                columns.append('pickup_lati')
                values.append(row['pickup_lat'])
            if row.get('dropoff_lon'):
                columns.append('dropoff_logi')
                values.append(row['dropoff_lon'])
            if row.get('dropoff_lat'):
                columns.append('dropoff_lati')
                values.append(row['dropoff_lat'])
            columns.append('passenger_count')
            if row.get('passenger_count'):
                values.append(int(float(row['passenger_count'])))
            else:
                values.append(1000)
            if row.get('trip_distance'):
                columns.append('trip_distance')
                values.append(float(row['trip_distance']))
            if row.get('fare_amount'):
                columns.append('fare_amount')
                values.append(float(row['fare_amount']))

            query = f"INSERT INTO bdabd.trips ({', '.join(columns)}) VALUES ({', '.join(['%s']*len(values))})"

            # inc_passenger_counts = SimpleStatement(
            #     "UPDATE passenger_counts SET total_trips = total_trips + 1 WHERE passenger_count = %s",
            #     passenger_count,
            #     consistency_level=ConsistencyLevel.ONE
            # )
            # session.execute(stmt_select, timeout=200)


            batch.add(SimpleStatement(query), tuple(values))
            total_events += 1
            batch_count += 1

            if batch_count >= batch_size:
                session.execute(batch, timeout=120)

                written_events += batch_count

                batch.clear()
                batch_count = 0

                if written_events % 10_000 == 0:
                    elapsed = time.time() - start_time
                    print(f"Written: {written_events}")
                    print(f"Write throughput: {written_events / elapsed:.0f} events/s", flush=True)

            
        except Exception as e:
            logger.warning(f"Skipping row {row}: {e}")
            skippedrows = skippedrows+1


if batch_count > 0:
    session.execute(batch, timeout=120)
    written_events += batch_count
end_time = time.time()
elapsed_seconds = end_time - start_time
print(f"Consumer finished in {elapsed_seconds:.2f} seconds", flush=True)
print(f"number of skipped rows: {skippedrows} row", flush=True)



print("==== THROUGHPUT ====", flush=True)
print(f"Total events: {written_events}", flush=True)
print(f"Throughput: {written_events / elapsed_seconds:.0f} events/s", flush=True)
print("==== PARTITION KEY DISTRIBUTION ====", flush=True)
print(dict(per_partition_count), flush=True)