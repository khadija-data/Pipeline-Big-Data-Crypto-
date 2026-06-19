# 🚀 Crypto Data Pipeline

## 📌 Description

Ce projet met en place un pipeline de données complet pour collecter, transformer, stocker et analyser des données de cryptomonnaies provenant de l'API CoinGecko.

L'architecture suit le modèle **Medallion Architecture** avec trois couches :

* **Bronze** : données brutes JSON
* **Silver** : données nettoyées en Parquet
* **Gold** : modèle dimensionnel (faits et dimensions)

Le pipeline est automatisé avec Airflow, stocké dans MinIO, chargé dans Snowflake et visualisé avec Tableau.

---

## 🛠️ Technologies utilisées

* Python
* Pandas
* CoinGecko API
* MinIO
* Snowflake
* Apache Airflow
* Tableau

---

## 🏗️ Architecture

```text
CoinGecko API
      ↓
Bronze (JSON)
      ↓
Silver (Parquet)
      ↓
Gold (Star Schema)
      ↓
Snowflake
      ↓
Tableau
```

---

## 📊 Modèle Dimensionnel

### Dimension Crypto (dim_crypto)

* crypto_key
* crypto_id
* crypto_name
* symbol
* market_cap_rank

### Dimension Date (dim_date)

* date_key
* full_date
* day
* month
* year
* week
* quarter

### Table de Faits (fact_crypto_market)

* crypto_key
* date_key
* current_price
* high_24h
* low_24h
* total_volume
* market_cap
* price_change_24h
* price_change_percentage_24h

---

## 🔄 Pipeline ETL

### Étape 1 : Bronze

* Connexion à CoinGecko API
* Collecte des données
* Sauvegarde JSON dans MinIO

### Étape 2 : Silver

* Lecture des fichiers JSON
* Nettoyage des données
* Conversion en Parquet

### Étape 3 : Gold

* Création des dimensions
* Création de la table de faits
* Vérification des clés

### Étape 4 : Snowflake

* Création des tables
* Chargement des données

### Étape 5 : Airflow

DAG quotidien :

```text
ingest_bronze
    >>
transform_silver
    >>
build_gold_model
    >>
load_snowflake
```

---

## 📈 Dashboard Tableau

### Visualisations

* KPI Cards
* Évolution du prix des cryptos
* Top 10 cryptos par volume
* Heatmap des variations
* Scatter Plot Volume vs Prix
* Vue détaillée par crypto

### Dashboards

* Dashboard principal : comparaison de plusieurs cryptos
* Dashboard détail : analyse complète d'une crypto

---

## ✅ Résultat

Pipeline automatisé permettant de transformer des données brutes de cryptomonnaies en indicateurs analytiques exploitables dans Tableau.

---
