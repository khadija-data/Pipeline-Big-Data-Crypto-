import requests
import json
import os
import sys
from datetime import datetime
from minio import Minio

# ==========================
# Connexion MinIO
# ==========================

minio_host = os.getenv("MINIO_HOST", "localhost:9000")

client = Minio(
    minio_host,
    access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
    secure=False
)

# ==========================
# Date d'exécution
# ==========================

if len(sys.argv) > 1:
    ds = sys.argv[1]
    now = datetime.strptime(ds, "%Y-%m-%d")
else:
    now = datetime.now()
    print("⚠️  Aucune date passée en argument, utilisation de datetime.now()")

# ==========================
# Extraction CoinGecko
# ==========================

URL = "https://api.coingecko.com/api/v3/coins/markets"

PARAMS = {
    "vs_currency": "usd",
    "order": "market_cap_desc",
    "per_page": 100,
    "page": 1,
    "sparkline": False
}

try:
    response = requests.get(URL, params=PARAMS, timeout=30)
    response.raise_for_status()
    data = response.json()

    # ==========================
    # Sauvegarde locale Bronze
    # ==========================

    folder = f"/opt/airflow/data/bronze/{now.year}/{now.month:02d}/{now.day:02d}"
    os.makedirs(folder, exist_ok=True)
    filepath = f"{folder}/raw.json"

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=4)

    print(f"✅ Fichier Bronze créé : {filepath}")

    # ==========================
    # Upload MinIO
    # ==========================

    bucket_name = "crypto-bronze"

    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"✅ Bucket '{bucket_name}' créé")

    object_name = f"{now.year}/{now.month:02d}/{now.day:02d}/raw.json"

    client.fput_object(bucket_name, object_name, filepath)

    print(f"✅ Uploadé vers MinIO : {bucket_name}/{object_name}")
    print("✅ Bronze ingestion successful")

except requests.exceptions.Timeout:
    print("❌ Timeout Error")

except requests.exceptions.HTTPError as e:
    print(f"❌ HTTP Error: {e}")

except Exception as e:
    print(f"❌ Unexpected Error: {e}")
