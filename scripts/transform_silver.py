import sys
import pandas as pd
from pathlib import Path
from datetime import datetime
from minio import Minio

# ==========================
# 1. Date d'exécution Airflow
# ==========================

# Reçoit {{ ds }} depuis le BashOperator (ex: "2026-06-14")
if len(sys.argv) > 1:
    ds = sys.argv[1]
    today = datetime.strptime(ds, "%Y-%m-%d")
else:
    today = datetime.now()
    print("⚠️  Aucune date passée en argument, utilisation de datetime.now()")

# ==========================
# 2. Lecture JSON Bronze
# ==========================

json_file = Path(f"/opt/airflow/data/bronze/{today.year}/{today.month:02d}/{today.day:02d}/raw.json")

print(f"Reading: {json_file}")

if not json_file.exists():
    raise FileNotFoundError(f"Fichier bronze introuvable : {json_file}")

df = pd.read_json(json_file)

# ==========================
# 3. Normalisation colonnes
# ==========================

df.columns = (
    df.columns
    .str.lower()
    .str.strip()
)

# ==========================
# 4. Suppression colonnes inutiles
# ==========================

columns_to_drop = ["image", "roi"]
df.drop(columns=[c for c in columns_to_drop if c in df.columns], inplace=True)

# ==========================
# 5. Conversion dates
# ==========================

date_columns = ["last_updated", "ath_date", "atl_date"]

for col in date_columns:
    if col in df.columns:
        df[col] = pd.to_datetime(df[col], utc=True)

# ==========================
# 6. Gestion valeurs manquantes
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
    if col in df.columns:
        df[col] = df[col].fillna(df[col].median())

# max_supply intentionnellement laissé NULL (cryptos sans limite d'émission)

# ==========================
# 7. Suppression doublons
# ==========================

df.drop_duplicates(inplace=True)

# ==========================
# 8. Vérification qualité
# ==========================

print("\n===== INFO DATAFRAME =====")
print(df.info())

print("\n===== VALEURS MANQUANTES =====")
print(df.isnull().sum())

print("\n===== APERCU =====")
print(df.head())

# ==========================
# 9. Sauvegarde Silver Parquet
# ==========================

# Chemin absolu partitionné par date (cohérent avec la couche Bronze)
output_dir = Path(f"/opt/airflow/data/silver/{today.year}/{today.month:02d}/{today.day:02d}")
output_dir.mkdir(parents=True, exist_ok=True)
output_file = output_dir / "crypto_market.parquet"

df.to_parquet(output_file, engine="pyarrow", index=False)

print(f"\nFichier Silver créé : {output_file}")
print(f"Taille : {output_file.stat().st_size} bytes")

# ==========================
# 10. Vérification lecture
# ==========================

df_check = pd.read_parquet(output_file)
print(f"\nShape : {df_check.shape}")
print(df_check.head())

# ==========================
# 11. Upload MinIO
# ==========================

# ⚠️ Utiliser le nom du service Docker, pas "localhost"
client = Minio(
    "minio:9000",           # <- nom du service dans docker-compose.yml
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

# Chemin objet partitionné par date dans le bucket
object_name = f"{today.year}/{today.month:02d}/{today.day:02d}/crypto_market.parquet"

client.fput_object(
    bucket_name="crypto-silver",
    object_name=object_name,
    file_path=str(output_file)
)

print(f"✅ Parquet envoyé vers MinIO : crypto-silver/{object_name}")