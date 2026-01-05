from pymongo import MongoClient
import time

mongo = MongoClient("mongodb://localhost:27017")
collection = mongo.nyc_taxi.taxi_events

start = time.time()
count = collection.count_documents({})
end = time.time()

print(f"Documents ingérés : {count}")
print(f"Temps de comptage : {end - start:.2f}s")