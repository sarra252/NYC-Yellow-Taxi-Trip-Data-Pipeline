import pandas as pd

df = pd.read_parquet('data/processed/taxi_trips_enriched.parquet')

print("="*60)
print(f"Nombre total de trajets : {len(df)}")
print("="*60)
print("\nColonnes disponibles :")
print(df.columns.tolist())
print("\n5 premiers trajets :")
print(df.head())
print("\nStatistiques :")
print(df.describe())
print("\nDistribution par borough :")
print(df['pickup_borough'].value_counts())
