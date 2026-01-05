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
logger = logging.getLogger()
CSV_FILE = "/data/taxi_trips.csv"
cluster = Cluster(['cassandra1','cassandra2','cassandra3'], port=9042)
session = cluster.connect()
session.set_keyspace('bdabd')
session.default_consistency_level = ConsistencyLevel.ONE

def timed(label, fn):
    start = time.time()
    result = fn()
    elapsed = time.time() - start
    print(f"[{label}] elapsed = {elapsed:.3f}s")
    return result, elapsed
def load_boroughs():
    rows = session.execute("select * fROM bdabd.borough", timeout=4000)
    return [r.idb for r in rows]
def load_passenger_counts():
    rows = session.execute(
        "select * fROM bdabd.passenger_counts"
    , timeout=4000)
    return sorted({r.passenger_count for r in rows})
borough_list = load_boroughs()
# PASSENGER_COUNTS = load_passenger_counts()
def benchmark_avg_count_by_borough():
    results = []
    stmt = SimpleStatement(
        "SELECT count(*) FROM bdabd.trips WHERE pickup_borough_id=%s AND idh=%s"
    )
    for borough in borough_list:
        hourly_counts = []
        for idh in range(24):
            row = session.execute(stmt, (borough, idh), timeout=4000).one()
            if row and row.count is not None:
                hourly_counts.append(row.count)
        borough_avg = (
            sum(hourly_counts) / len(hourly_counts)
            if hourly_counts else 0.0
        )
        results.append((borough, borough_avg))
    results.sort(key=lambda x: x[1], reverse=True)
    return results

def benchmark_hourly_avg_fare_by_borough():
    results = []
    stmt = SimpleStatement(
        "SELECT avg(fare_amount) "
        "FROM bdabd.trips "
        "WHERE pickup_borough_id=%s AND idh=%s"
    )
    for borough in borough_list:
        hourly_avgs = []
        for idh in range(24):
            row = session.execute(stmt, (borough, idh), timeout=4000).one()
            if row and row.system_avg_fare_amount is not None:
                hourly_avgs.append(row.system_avg_fare_amount)
        borough_avg = (
            sum(hourly_avgs) / len(hourly_avgs)
            if hourly_avgs else 0.0
        )
        results.append((borough, borough_avg))
    results.sort(key=lambda x: x[1], reverse=True)
    return results

# PASSENGER_COUNTS = [0, 3, 4, 5, 6, 7, 8]
def benchmark_count_by_passenger_count():
    results = []
    stmt = SimpleStatement(
        "SELECT count(*) as cnt FROM bdabd.trips "
        "WHERE pickup_borough_id=%s AND idh=%s AND passenger_count=%s " 
        "ALLOW FILTERING"
    )
    for pc in PASSENGER_COUNTS:
        total_count = 0
        for borough in borough_list:
            for idh in range(24):
                row = session.execute(stmt, (borough, idh, pc), timeout=4000).one()
                if row and row.cnt is not None:
                    total_count += row.cnt
        results.append((pc, total_count))
    results.sort(key=lambda x: x[0])
    return results
def passenger_count_sec_table():
    results = []
    stmt = SimpleStatement("SELECT passenger_count, total_trips FROM bdabd.passenger_counts")
    for row in session.execute(stmt):
        results.append((row.passenger_count, row.total_trips))
    results.sort(key=lambda x: x[0])
    return results
def passenger_count_materialized_view():
    results = []
    for pc in PASSENGER_COUNTS:
        stmt = SimpleStatement(
            "SELECT count(*) as cnt FROM bdabd.trips_by_passenger_count "
            "WHERE passenger_count=%s ALLOW FILTERING"
        )
        row = session.execute(stmt, (pc,)).one()
        total_count = row.cnt if row and row.cnt is not None else 0
        results.append((pc, total_count))
    results.sort(key=lambda x: x[0])
    return results

def benchmark_invalid_trips():
    invalid = []
    stmt_passenger = SimpleStatement(
        "SELECT trip_id, pickup_borough_id, idh FROM bdabd.trips "
        "WHERE pickup_borough_id=%s AND idh=%s AND passenger_count <= 0 ALLOW FILTERING",
        fetch_size=1000
    )
    stmt_coords = SimpleStatement(
        "SELECT trip_id, pickup_borough_id, idh, pickup_logi, dropoff_logi, pickup_lati, dropoff_lati "
        "FROM bdabd.trips WHERE pickup_borough_id=%s AND idh=%s ALLOW FILTERING",
        fetch_size=1000
    )
    stmt_fare_distance = SimpleStatement(
        "SELECT trip_id, pickup_borough_id, idh, fare_amount, trip_distance "
        "FROM bdabd.trips WHERE pickup_borough_id=%s AND idh=%s ALLOW FILTERING",
        fetch_size=1000
    )
    for borough in borough_list:
        for idh in range(24):
            rows_pc = session.execute(stmt_passenger, (borough, idh), timeout=4000)
            pc_set = {r.trip_id for r in rows_pc}
            rows_coords = session.execute(stmt_coords, (borough, idh), timeout=4000)
            coords_set = {r.trip_id for r in rows_coords if r.pickup_logi == r.dropoff_logi and r.pickup_lati == r.dropoff_lati}
            rows_fd = session.execute(stmt_fare_distance, (borough, idh), timeout=4000)
            fd_set = {r.trip_id for r in rows_fd if (r.fare_amount is not None and r.fare_amount <= 0)
                      or (r.trip_distance is not None and r.trip_distance <= 0)}
            invalid_ids = pc_set | coords_set | fd_set 
            invalid.extend(invalid_ids)
    return sorted(invalid)

def run_all_benchmarks():
    results = {}
    results["count_by_borough"], t1 = timed(
        "BENCH 1 - COUNT BY BOROUGH",
        benchmark_avg_count_by_borough
    )
    print(f"{results['count_by_borough']}")
    results["sum_fare_by_borough"], t2 = timed(
        "BENCH 2 - SUM FARE BY BOROUGH",
        benchmark_hourly_avg_fare_by_borough
    )
    print(f"{results['sum_fare_by_borough']}")
    results["count_by_passenger"], t3 = timed(
        "BENCH 3 - COUNT BY PASSENGER_COUNT",
        benchmark_count_by_passenger_count
    )
    print(f"{results['count_by_passenger']}")
    results["count_by_passengersec"], t31 = timed(
        "BENCH 3 - COUNT BY PASSENGER_COUNT using sec table",
        passenger_count_sec_table
    )
    results["count_by_passengerview"], t32 = timed(
        "BENCH 3 - COUNT BY PASSENGER_COUNT using materialized view",
        passenger_count_materialized_view
    )
    results["invalid_trips"], t4 = timed(
        "BENCH 4 - INVALID TRIP SCAN",
        benchmark_invalid_trips
    )
    print(f"Invalid trips found: {len(results['invalid_trips'])}")
    return results
if __name__ == "__main__":
    global_start = time.time()
    run_all_benchmarks()
