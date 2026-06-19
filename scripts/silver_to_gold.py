import sys
import os
import pandas as pd
import s3fs
from pathlib import Path
from datetime import datetime

# ============================================================
# Date d'exécution
# ============================================================

if len(sys.argv) > 1:
    ds = sys.argv[1]
    now = datetime.strptime(ds, "%Y-%m-%d")
else:
    now = datetime.now()
    print("⚠️  Aucune date passée en argument, utilisation de datetime.now()")

year  = now.strftime("%Y")
month = now.strftime("%m")
day   = now.strftime("%d")

# ============================================================
# Configuration MinIO
# ============================================================

# "minio" = nom du service Docker ; sur Windows définir MINIO_HOST=localhost
minio_host = os.getenv("MINIO_HOST", "minio")
minio_port = os.getenv("MINIO_PORT", "9000")
endpoint   = f"http://{minio_host}:{minio_port}"

STORAGE_OPTIONS = {
    "key": os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    "secret": os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    "client_kwargs": {
        "endpoint_url": endpoint
    }
}

fs = s3fs.S3FileSystem(
    key=STORAGE_OPTIONS["key"],
    secret=STORAGE_OPTIONS["secret"],
    endpoint_url=endpoint
)

# Chemin absolu Silver partitionné par date
BASE_PATH = os.getenv("AIRFLOW_HOME", "/opt/airflow")
LOCAL_GOLD_DIR = Path(f"{BASE_PATH}/data/gold/{year}/{month}/{day}")

# ============================================================
# Lecture Silver Layer (chemin partitionné par date)
# ============================================================

print("Lecture des données Silver...")

silver_s3_path = f"s3://crypto-silver/{year}/{month}/{day}/crypto_market.parquet"
silver_local_path = f"{BASE_PATH}/data/silver/{year}/{month}/{day}/crypto_market.parquet"

# Essayer S3 d'abord, fallback local
try:
    silver_df = pd.read_parquet(silver_s3_path, storage_options=STORAGE_OPTIONS)
    print(f"✅ Lu depuis MinIO : {silver_s3_path}")
except Exception as e:
    print(f"⚠️  MinIO inaccessible ({e}), lecture locale...")
    silver_df = pd.read_parquet(silver_local_path)
    print(f"✅ Lu localement : {silver_local_path}")

print(f"Nombre de lignes : {len(silver_df)}")

print("\nColonnes Silver :")
print(silver_df.columns.tolist())

# ============================================================
# Harmonisation des noms de colonnes
# ============================================================

silver_df = silver_df.rename(columns={
    "id":           "crypto_id",
    "name":         "crypto_name",
    "last_updated": "snapshot_date"
})

# ============================================================
# Préparation Date
# ============================================================

silver_df["snapshot_date"] = pd.to_datetime(silver_df["snapshot_date"], utc=True)

# ============================================================
# DIMENSION CRYPTO
# ============================================================

print("\nConstruction dim_crypto...")

dim_crypto = (
    silver_df[["crypto_id", "crypto_name", "symbol", "market_cap_rank"]]
    .drop_duplicates()
    .reset_index(drop=True)
)

print(f"dim_crypto : {len(dim_crypto)} lignes")

# ============================================================
# DIMENSION DATE
# ============================================================

print("\nConstruction dim_date...")

dim_date = pd.DataFrame({
    "full_date": sorted(silver_df["snapshot_date"].dt.date.unique())
})

dim_date["date_id"] = range(1, len(dim_date) + 1)
dim_date["year"]    = pd.to_datetime(dim_date["full_date"]).dt.year
dim_date["month"]   = pd.to_datetime(dim_date["full_date"]).dt.month
dim_date["day"]     = pd.to_datetime(dim_date["full_date"]).dt.day

dim_date = dim_date[["date_id", "full_date", "year", "month", "day"]]

print(f"dim_date : {len(dim_date)} lignes")

# ============================================================
# FACT MARKET
# ============================================================

print("\nConstruction fact_market...")

fact_market = silver_df.copy()
fact_market["full_date"] = fact_market["snapshot_date"].dt.date

fact_market = fact_market.merge(
    dim_date[["date_id", "full_date"]],
    on="full_date",
    how="left"
)

fact_market["fact_id"] = range(1, len(fact_market) + 1)

fact_market = fact_market[[
    "fact_id", "crypto_id", "date_id",
    "current_price", "high_24h", "low_24h",
    "total_volume", "market_cap",
    "price_change_24h", "price_change_percentage_24h"
]]

print(f"fact_market : {len(fact_market)} lignes")

# ============================================================
# Vérification intégrité référentielle
# ============================================================

print("\nVérification des clés étrangères...")

invalid_crypto = (~fact_market["crypto_id"].isin(dim_crypto["crypto_id"])).sum()
invalid_date   = (~fact_market["date_id"].isin(dim_date["date_id"])).sum()

print(f"Clés crypto invalides : {invalid_crypto}")
print(f"Clés date invalides   : {invalid_date}")

if invalid_crypto > 0:
    raise Exception("Erreur FK crypto_id")
if invalid_date > 0:
    raise Exception("Erreur FK date_id")

print("✅ Intégrité référentielle validée")

# ============================================================
# Sauvegarde Gold Layer
# ============================================================

print("\nSauvegarde Gold Layer...")

LOCAL_GOLD_DIR.mkdir(parents=True, exist_ok=True)

# Créer bucket crypto-gold si nécessaire
from minio import Minio
minio_client = Minio(
    f"{minio_host}:{minio_port}",
    access_key=STORAGE_OPTIONS["key"],
    secret_key=STORAGE_OPTIONS["secret"],
    secure=False
)
if not minio_client.bucket_exists("crypto-gold"):
    minio_client.make_bucket("crypto-gold")
    print("✅ Bucket 'crypto-gold' créé")

tables = {
    "dim_crypto":  dim_crypto,
    "dim_date":    dim_date,
    "fact_market": fact_market
}

for name, df in tables.items():
    local_path = LOCAL_GOLD_DIR / f"{name}.parquet"
    s3_path    = f"s3://crypto-gold/{year}/{month}/{day}/{name}.parquet"

    # Sauvegarde locale
    df.to_parquet(local_path, index=False)
    print(f"✅ {name} sauvegardé localement : {local_path}")

    # Upload MinIO
    try:
        df.to_parquet(s3_path, index=False, storage_options=STORAGE_OPTIONS)
        print(f"✅ {name} uploadé vers MinIO : {s3_path}")
    except Exception as e:
        print(f"⚠️  Upload MinIO échoué pour {name} : {e}")

# ============================================================
# Résumé
# ============================================================

print("\n===================================")
print("GOLD LAYER TERMINÉ")
print("===================================")
print(f"dim_crypto  : {len(dim_crypto)} lignes")
print(f"dim_date    : {len(dim_date)} lignes")
print(f"fact_market : {len(fact_market)} lignes")
print("===================================")

# Vérification finale
try:
    print("\nContenu du bucket crypto-gold :")
    print(fs.ls(f"crypto-gold/{year}/{month}/{day}"))

    test = pd.read_parquet(
        f"s3://crypto-gold/{year}/{month}/{day}/fact_market.parquet",
        storage_options=STORAGE_OPTIONS
    )
    print(test.head())
    print(test.shape)
except Exception as e:
    print(f"⚠️  Vérification MinIO échouée : {e}")