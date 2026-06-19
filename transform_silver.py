import pandas as pd

# ==========================
# 1. Lecture JSON Bronze
# ==========================
from pathlib import Path
from datetime import datetime

# APRÈS
import sys
date_str = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m-%d")
year, month, day = date_str.split("-")
json_file = Path(f"/opt/airflow/data/bronze/{year}/{month}/{day}/raw.json")

print("Reading:", json_file)

df = pd.read_json(json_file)

# ==========================
# 2. Normalisation colonnes
# ==========================

df.columns = (
    df.columns
    .str.lower()
    .str.strip()
)

# ==========================
# 3. Suppression colonnes inutiles
# ==========================

columns_to_drop = ["image", "roi"]

df.drop(columns=columns_to_drop, inplace=True)

# ==========================
# 4. Conversion dates
# ==========================

date_columns = [
    "last_updated",
    "ath_date",
    "atl_date"
]

for col in date_columns:
    df[col] = pd.to_datetime(df[col])

# ==========================
# 5. Gestion valeurs manquantes
# ==========================

numeric_cols = [
    "high_24h",
    "low_24h",
    "price_change_24h",
    "price_change_percentage_24h",
    "market_cap_change_24h",
    "market_cap_change_percentage_24h"
]

for col in numeric_cols:
    df[col] = df[col].fillna(df[col].median())

# IMPORTANT :
# max_supply reste NULL car plusieurs cryptos
# n'ont pas de limite maximale d'émission

# ==========================
# 6. Suppression doublons
# ==========================

df.drop_duplicates(inplace=True)

# ==========================
# 7. Vérification qualité
# ==========================

print("\n===== INFO DATAFRAME =====")
print(df.info())

print("\n===== VALEURS MANQUANTES =====")
print(df.isnull().sum())

print("\n===== APERCU =====")
print(df.head())

# ==========================
# 8. Sauvegarde Silver Parquet
# ==========================

output_file = "data/silver/crypto_market.parquet"

df.to_parquet(
    output_file,
    engine="pyarrow",
    index=False
)

print(f"\nFichier Silver créé : {output_file}")
import os

print("File exists:", os.path.exists("data/silver/crypto_market.parquet"))
print("File size:", os.path.getsize("data/silver/crypto_market.parquet"))
import pandas as pd

df = pd.read_parquet("data/silver/crypto_market.parquet")

print(df.shape)
print(df.head())
from minio import Minio

client = Minio(
    "minio:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

client.fput_object(
    bucket_name="crypto-silver",
    object_name="crypto_market.parquet",
    file_path="data/silver/crypto_market.parquet"
)

print("Parquet envoyé vers crypto-silver")