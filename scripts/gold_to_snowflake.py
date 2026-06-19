import pandas as pd
import snowflake.connector

# =====================================================
# CONFIGURATION SNOWFLAKE
# =====================================================

conn = snowflake.connector.connect(
    user="KHADIJA",
    password="Snowflake123//",
    account="IQTAGLT-IU51886",
    warehouse="COMPUTE_WH",
    database="CRYPTO_DW",
    schema="GOLD",
    autocommit=True
)

cursor = conn.cursor()

print("✅ Connexion Snowflake réussie")

# =====================================================
# CREATE TABLES (CLEAN VERSION)
# =====================================================

cursor.execute("""
CREATE TABLE IF NOT EXISTS DIM_CRYPTO (
    CRYPTO_ID STRING,
    CRYPTO_NAME STRING,
    SYMBOL STRING,
    MARKET_CAP_RANK INTEGER
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS DIM_DATE (
    DATE_ID INTEGER,
    FULL_DATE DATE,
    YEAR INTEGER,
    MONTH INTEGER,
    DAY INTEGER
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS FACT_MARKET (
    FACT_ID INTEGER,
    CRYPTO_ID STRING,
    DATE_ID INTEGER,
    CURRENT_PRICE FLOAT,
    HIGH_24H FLOAT,
    LOW_24H FLOAT,
    TOTAL_VOLUME FLOAT,
    MARKET_CAP FLOAT,
    PRICE_CHANGE_24H FLOAT,
    PRICE_CHANGE_PERCENTAGE_24H FLOAT
)
""")

print("📦 Tables vérifiées/créées")

# =====================================================
# TRUNCATE TABLES
# =====================================================

cursor.execute("TRUNCATE TABLE FACT_MARKET")
cursor.execute("TRUNCATE TABLE DIM_CRYPTO")
cursor.execute("TRUNCATE TABLE DIM_DATE")

print("🧹 Tables vidées")

# =====================================================
# LOAD GOLD DATA
# =====================================================

dim_crypto = pd.read_parquet("data/gold/dim_crypto.parquet")
dim_date = pd.read_parquet("data/gold/dim_date.parquet")
fact_market = pd.read_parquet("data/gold/fact_market.parquet")

print("\n📊 Gold Layer chargée")
print("DIM_CRYPTO :", dim_crypto.shape)
print("DIM_DATE   :", dim_date.shape)
print("FACT       :", fact_market.shape)

# =====================================================
# CLEAN DATA (IMPORTANT FIX)
# =====================================================

dim_crypto = dim_crypto.fillna(0)
dim_date = dim_date.fillna(0)
fact_market = fact_market.fillna(0)

# =====================================================
# BULK INSERT FUNCTION
# =====================================================

def bulk_insert(df, query):
    data = list(df.itertuples(index=False, name=None))
    cursor.executemany(query, data)

# =====================================================
# INSERT DIM_CRYPTO
# =====================================================

bulk_insert(
    dim_crypto,
    """
    INSERT INTO DIM_CRYPTO
    VALUES (%s,%s,%s,%s)
    """
)

print(f"✅ DIM_CRYPTO loaded: {len(dim_crypto)} rows")

# =====================================================
# INSERT DIM_DATE
# =====================================================

bulk_insert(
    dim_date,
    """
    INSERT INTO DIM_DATE
    VALUES (%s,%s,%s,%s,%s)
    """
)

print(f"✅ DIM_DATE loaded: {len(dim_date)} rows")

# =====================================================
# INSERT FACT_MARKET
# =====================================================

bulk_insert(
    fact_market,
    """
    INSERT INTO FACT_MARKET
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """
)

print(f"✅ FACT_MARKET loaded: {len(fact_market)} rows")

# =====================================================
# VALIDATION
# =====================================================

cursor.execute("SELECT COUNT(*) FROM DIM_CRYPTO")
print("DIM_CRYPTO COUNT:", cursor.fetchone()[0])

cursor.execute("SELECT COUNT(*) FROM DIM_DATE")
print("DIM_DATE COUNT:", cursor.fetchone()[0])

cursor.execute("SELECT COUNT(*) FROM FACT_MARKET")
print("FACT_MARKET COUNT:", cursor.fetchone()[0])

# =====================================================
# CLOSE CONNECTION
# =====================================================

cursor.close()
conn.close()

print("🎯 Connexion fermée - Load terminé")