#!/usr/bin/env python3
"""
Export du dataset enrichi en JSONL (un événement JSON par ligne).
"""

import os
import json
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

load_dotenv()

def build_event(row):
    """Construit un événement JSON à partir d'une ligne du DataFrame."""
    import pandas as pd  # pour pd.notna dans cette fonction

    return {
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

if __name__ == "__main__":
    PROCESSED_PATH = Path(os.getenv("PROCESSED_PATH", "./data/processed/"))
    dataset_file = PROCESSED_PATH / "taxi_trips_enriched.parquet"
    output_file = PROCESSED_PATH / "taxi_trips_enriched.jsonl"

    print(f"Lecture du dataset : {dataset_file}")
    df = pd.read_parquet(dataset_file)

    print(f"Export en JSONL vers : {output_file}")
    with open(output_file, "w", encoding="utf-8") as f:
        for _, row in df.iterrows():
            event = build_event(row)
            f.write(json.dumps(event, ensure_ascii=False) + "\n")

    print(f"Terminé : {len(df)} événements écrits dans {output_file}")
