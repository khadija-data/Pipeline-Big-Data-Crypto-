readme_content = """
# 🚀 Crypto Data Pipeline - Medallion Architecture

## Présentation du projet

Ce projet a pour objectif de construire une plateforme Data complète permettant de collecter, transformer, stocker et analyser des données de cryptomonnaies provenant de l'API CoinGecko.

Architecture :

CoinGecko API → Bronze → Silver → Gold → Snowflake → Tableau

## Technologies utilisées

- Python
- Pandas
- MinIO
- Snowflake
- Apache Airflow
- Tableau
- CoinGecko API

## Architecture Medallion

### Bronze Layer

Stockage des données brutes JSON.

Exemple :

crypto-bronze/YYYY/MM/DD/raw.json

### Silver Layer

Données nettoyées et standardisées.

Format : Parquet

Colonnes :

- crypto_id
- crypto_name
- symbol
- market_cap_rank
- current_price
- high_24h
- low_24h
- total_volume
- market_cap
- price_change_24h
- price_change_percentage_24h
- collected_at

### Gold Layer

Modèle dimensionnel :

#### dim_crypto

| Colonne | Type |
|----------|----------|
| crypto_key | INTEGER |
| crypto_id | STRING |
| crypto_name | STRING |
| symbol | STRING |
| market_cap_rank | INTEGER |

#### dim_date

| Colonne | Type |
|----------|----------|
| date_key | INTEGER |
| full_date | DATE |
| day | INTEGER |
| month | INTEGER |
| year | INTEGER |
| week | INTEGER |
| quarter | INTEGER |
| day_name | STRING |

#### fact_crypto_market

| Colonne | Type |
|----------|----------|
| fact_id | INTEGER |
| crypto_key | INTEGER |
| date_key | INTEGER |
| current_price | FLOAT |
| high_24h | FLOAT |
| low_24h | FLOAT |
| total_volume | FLOAT |
| market_cap | FLOAT |
| price_change_24h | FLOAT |
| price_change_percentage_24h | FLOAT |

## Pipeline

1. Ingestion Bronze
2. Transformation Silver
3. Construction Gold
4. Chargement Snowflake
5. Orchestration Airflow

DAG :

ingest_bronze
    >>
transform_silver
    >>
build_gold_model
    >>
load_snowflake

## Dashboard Tableau

Visualisations :

- KPI Cards
- Courbe d'évolution des prix
- Top 10 volumes
- Heatmap
- Scatter Plot
- Dashboard détail par crypto

## Auteur

Projet Data Engineering & Data Analytics
"""

with open("README.md", "w", encoding="utf-8") as f:
    f.write(readme_content)

print("README.md créé avec succès.")