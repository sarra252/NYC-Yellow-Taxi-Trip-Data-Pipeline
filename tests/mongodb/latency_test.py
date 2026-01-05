import time
import matplotlib.pyplot as plt
from pymongo import MongoClient

mongo = MongoClient("mongodb://localhost:27017")
collection = mongo.nyc_taxi.taxi_events

latencies = []

for i in range(1000):
    start = time.time()
    collection.insert_one({"test_id": i, "ts": time.time()})
    latencies.append(time.time() - start)

plt.plot(latencies)
plt.xlabel("Insertion #")
plt.ylabel("Latency (seconds)")
plt.title("MongoDB Insert Latency")
plt.show()