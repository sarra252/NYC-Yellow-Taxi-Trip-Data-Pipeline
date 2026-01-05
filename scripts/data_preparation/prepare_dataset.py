#!/usr/bin/env python3
"""
Preparation du dataset NYC Taxi Trips :
- Selection des colonnes utiles
- Ajout des boroughs via taxi_zone_lookup
- Ajout de coordonnees via le shapefile
- Conversion en coordonnees WGS84 (lon/lat standard)
"""

import os
import pandas as pd
import geopandas as gpd
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()


def prepare_dataset(parquet_file, zone_lookup_file, shapefile_path, output_file):
    """
    Prepare le dataset enrichi pour Kafka.

    Args:
        parquet_file (str): Chemin vers "yellow_tripdata_2024-01.parquet".
        zone_lookup_file (str): Chemin vers "taxi_zone_lookup.csv".
        shapefile_path (str): Chemin vers "taxi_zones.shp".
        output_file (str): Fichier de sortie enrichi.
    """
    print("Lecture du dataset taxi...")
    df = pd.read_parquet(parquet_file)

    columns = [
        "tpep_pickup_datetime",
        "PULocationID",
        "DOLocationID",
        "passenger_count",
        "trip_distance",
        "fare_amount"
    ]
    df = df[columns].copy()
    df = df.rename(columns={"tpep_pickup_datetime": "pickup_datetime"})

    print("Chargement des zones geographiques...")
    zones = pd.read_csv(zone_lookup_file)

    # Jointure pickup borough
    df = df.merge(
        zones[["LocationID", "Borough"]],
        left_on="PULocationID",
        right_on="LocationID",
        how="left",
        suffixes=("", "_pickup")
    )
    df = df.rename(columns={"Borough": "pickup_borough"})
    df = df.drop(columns=["LocationID"], errors="ignore")

    # Jointure dropoff borough
    df = df.merge(
        zones[["LocationID", "Borough"]],
        left_on="DOLocationID",
        right_on="LocationID",
        how="left",
        suffixes=("", "_dropoff")
    )
    df = df.rename(columns={"Borough": "dropoff_borough"})
    df = df.drop(columns=["LocationID"], errors="ignore")

    print("Extraction des coordonnees depuis le shapefile...")
    gdf = gpd.read_file(shapefile_path)
    
    # Calculer centroïdes en projection originale
    gdf["lon"] = gdf.geometry.centroid.x
    gdf["lat"] = gdf.geometry.centroid.y

    # Jointure coordonnées pickup
    pickup_geo = gdf[["LocationID", "lon", "lat"]].rename(
        columns={"lon": "pickup_lon", "lat": "pickup_lat"}
    )
    df = df.merge(
        pickup_geo,
        left_on="PULocationID",
        right_on="LocationID",
        how="left"
    )
    df = df.drop(columns=["LocationID"], errors="ignore")

    # Jointure coordonnées dropoff
    dropoff_geo = gdf[["LocationID", "lon", "lat"]].rename(
        columns={"lon": "dropoff_lon", "lat": "dropoff_lat"}
    )
    df = df.merge(
        dropoff_geo,
        left_on="DOLocationID",
        right_on="LocationID",
        how="left"
    )
    df = df.drop(columns=["LocationID"], errors="ignore")

    print("Conversion des coordonnees en WGS84 (lon/lat standard)...")
    # Convertir pickup coordinates
    df_pickup_valid = df[df['pickup_lon'].notna() & df['pickup_lat'].notna()].copy()
    if len(df_pickup_valid) > 0:
        gdf_pickup = gpd.GeoDataFrame(
            df_pickup_valid,
            geometry=gpd.points_from_xy(df_pickup_valid['pickup_lon'], df_pickup_valid['pickup_lat']),
            crs='EPSG:2263'
        ).to_crs('EPSG:4326')
        df.loc[df_pickup_valid.index, 'pickup_lon'] = gdf_pickup.geometry.x
        df.loc[df_pickup_valid.index, 'pickup_lat'] = gdf_pickup.geometry.y

    # Convertir dropoff coordinates
    df_dropoff_valid = df[df['dropoff_lon'].notna() & df['dropoff_lat'].notna()].copy()
    if len(df_dropoff_valid) > 0:
        gdf_dropoff = gpd.GeoDataFrame(
            df_dropoff_valid,
            geometry=gpd.points_from_xy(df_dropoff_valid['dropoff_lon'], df_dropoff_valid['dropoff_lat']),
            crs='EPSG:2263'
        ).to_crs('EPSG:4326')
        df.loc[df_dropoff_valid.index, 'dropoff_lon'] = gdf_dropoff.geometry.x
        df.loc[df_dropoff_valid.index, 'dropoff_lat'] = gdf_dropoff.geometry.y

    # Nettoyer colonnes intermediaires
    df = df.drop(columns=["PULocationID", "DOLocationID"], errors="ignore")
    
    # Filtrer dates valides (janvier 2024 uniquement)
    print("Filtrage des dates (janvier 2024)...")
    df = df[(df['pickup_datetime'] >= '2024-01-01') & (df['pickup_datetime'] < '2024-02-01')]
    
    # Generer trip_id apres filtrage
    df = df.reset_index(drop=True).reset_index().rename(columns={"index": "trip_id"})
    
    # Selectionner colonnes finales dans l'ordre
    final_columns = [
        'trip_id',
        'pickup_datetime',
        'pickup_borough',
        'pickup_lon',
        'pickup_lat',
        'dropoff_borough',
        'dropoff_lon',
        'dropoff_lat',
        'passenger_count',
        'trip_distance',
        'fare_amount'
    ]
    df = df[final_columns]

    print(f"Sauvegarde dans {output_file} ...")
    df.to_parquet(output_file, index=False)

    print(f"Dataset prepare : {len(df)} trajets")
    print(f"Colonnes finales : {list(df.columns)}")
    print(f"Plage de dates : {df['pickup_datetime'].min()} a {df['pickup_datetime'].max()}")
    
    return df


if __name__ == "__main__":
    BASE_PATH = Path(os.getenv("DATA_PATH", "./data/raw/"))
    PROCESSED_PATH = Path(os.getenv("PROCESSED_PATH", "./data/processed/"))
    GEO_PATH = Path(os.getenv("GEO_PATH", "./data/geo/"))

    parquet_file = BASE_PATH / "yellow_tripdata_2024-01.parquet"
    zone_lookup = BASE_PATH / "taxi_zone_lookup.csv"
    shapefile = GEO_PATH / "taxi_zones" / "taxi_zones.shp"
    output = PROCESSED_PATH / "taxi_trips_enriched.parquet"

    PROCESSED_PATH.mkdir(exist_ok=True, parents=True)
    prepare_dataset(parquet_file, zone_lookup, shapefile, output)
