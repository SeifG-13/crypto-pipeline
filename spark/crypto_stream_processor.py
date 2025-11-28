"""
Spark Streaming - Crypto Data Processor
========================================
Ce script:
1. Consomme les données depuis Kafka (topic: crypto_prices)
2. Parse et transforme les données JSON
3. Calcule des métriques additionnelles
4. Sauvegarde les résultats dans Cassandra
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, current_timestamp, 
    when, lit, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, LongType, IntegerType, TimestampType
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============== CONFIGURATION ==============
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "crypto_prices"
CASSANDRA_HOST = "cassandra"
CASSANDRA_KEYSPACE = "crypto_analytics"
CASSANDRA_TABLE = "crypto_prices"


def create_spark_session():
    """
    Crée une session Spark avec les configurations nécessaires
    """
    logger.info("🚀 Création de la session Spark...")
    
    spark = SparkSession.builder \
        .appName("CryptoStreamProcessor") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1") \
        .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
        .config("spark.cassandra.connection.port", "9042") \
        .config("spark.cassandra.auth.username", "cassandra") \
        .config("spark.cassandra.auth.password", "cassandra") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    logger.info("✅ Session Spark créée avec succès!")
    
    return spark


def get_crypto_schema():
    """
    Définit le schéma des données crypto (structure attendue du JSON)
    """
    return StructType([
        StructField("coin_id", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("name", StringType(), True),
        StructField("current_price", DoubleType(), True),
        StructField("market_cap", LongType(), True),
        StructField("market_cap_rank", IntegerType(), True),
        StructField("total_volume", LongType(), True),
        StructField("high_24h", DoubleType(), True),
        StructField("low_24h", DoubleType(), True),
        StructField("price_change_24h", DoubleType(), True),
        StructField("price_change_percentage_24h", DoubleType(), True),
        StructField("circulating_supply", DoubleType(), True),
        StructField("last_updated", StringType(), True),
        StructField("processed_at", StringType(), True)
    ])


def read_from_kafka(spark):
    """
    ÉTAPE 1: Lit le stream depuis Kafka
    """
    logger.info(f"📡 Connexion à Kafka topic: {KAFKA_TOPIC}...")
    
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    logger.info("✅ Connexion Kafka établie!")
    return kafka_df


def parse_and_transform(kafka_df):
    """
    ÉTAPE 2: Parse le JSON et transforme les données
    
    PARSE: Kafka donne des bytes -> On convertit en String -> On parse le JSON
    TRANSFORM: On ajoute des colonnes calculées
    """
    schema = get_crypto_schema()
    
    # PARSE: bytes -> string -> struct -> columns
    parsed_df = kafka_df \
        .selectExpr("CAST(key AS STRING) as key", "CAST(value AS STRING) as value") \
        .select(
            col("key"),
            from_json(col("value"), schema).alias("data")
        ) \
        .select("key", "data.*")
    
    # TRANSFORM: Ajouter des colonnes calculées
    transformed_df = parsed_df \
        .withColumn("processing_time", current_timestamp()) \
        .withColumn(
            "price_volatility",
            spark_round(
                (col("high_24h") - col("low_24h")) / col("current_price") * 100, 
                2
            )
        ) \
        .withColumn(
            "market_cap_category",
            when(col("market_cap") > 100000000000, "Large Cap")      # > 100B
            .when(col("market_cap") > 10000000000, "Mid Cap")        # > 10B
            .when(col("market_cap") > 1000000000, "Small Cap")       # > 1B
            .otherwise("Micro Cap")
        ) \
        .withColumn(
            "price_trend",
            when(col("price_change_percentage_24h") > 5, "Strong Bullish")
            .when(col("price_change_percentage_24h") > 0, "Bullish")
            .when(col("price_change_percentage_24h") > -5, "Bearish")
            .otherwise("Strong Bearish")
        ) \
        .withColumn(
            "volume_to_market_cap_ratio",
            spark_round(col("total_volume") / col("market_cap") * 100, 4)
        )
    
    logger.info("✅ Données parsées et transformées!")
    return transformed_df


def create_cassandra_schema(spark):
    """
    Crée le keyspace et la table dans Cassandra si ils n'existent pas
    """
    from cassandra.cluster import Cluster
    
    logger.info("🗄️ Configuration de Cassandra...")
    
    try:
        cluster = Cluster([CASSANDRA_HOST])
        session = cluster.connect()
        
        # Create keyspace
        session.execute(f"""
            CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
        """)
        logger.info(f"✅ Keyspace '{CASSANDRA_KEYSPACE}' créé/vérifié")
        
        # Create table
        session.execute(f"""
            CREATE TABLE IF NOT EXISTS {CASSANDRA_KEYSPACE}.{CASSANDRA_TABLE} (
                coin_id TEXT,
                symbol TEXT,
                name TEXT,
                current_price DOUBLE,
                market_cap BIGINT,
                market_cap_rank INT,
                total_volume BIGINT,
                high_24h DOUBLE,
                low_24h DOUBLE,
                price_change_24h DOUBLE,
                price_change_percentage_24h DOUBLE,
                circulating_supply DOUBLE,
                price_volatility DOUBLE,
                market_cap_category TEXT,
                price_trend TEXT,
                volume_to_market_cap_ratio DOUBLE,
                processing_time TIMESTAMP,
                PRIMARY KEY ((coin_id), processing_time)
            ) WITH CLUSTERING ORDER BY (processing_time DESC)
        """)
        logger.info(f"✅ Table '{CASSANDRA_TABLE}' créée/vérifiée")
        
        cluster.shutdown()
        
    except Exception as e:
        logger.error(f"❌ Erreur Cassandra: {e}")
        raise


def write_to_cassandra(batch_df, batch_id):
    """
    ÉTAPE 3: Écrit chaque micro-batch dans Cassandra
    """
    if batch_df.count() > 0:
        logger.info(f"📝 Écriture batch {batch_id} ({batch_df.count()} records) dans Cassandra...")
        
        # Select only the columns we want to write
        output_df = batch_df.select(
            "coin_id", "symbol", "name", "current_price", "market_cap",
            "market_cap_rank", "total_volume", "high_24h", "low_24h",
            "price_change_24h", "price_change_percentage_24h", 
            "circulating_supply", "price_volatility", "market_cap_category",
            "price_trend", "volume_to_market_cap_ratio", "processing_time"
        )
        
        output_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .mode("append") \
            .options(
                table=CASSANDRA_TABLE, 
                keyspace=CASSANDRA_KEYSPACE
            ) \
            .save()
        
        logger.info(f"✅ Batch {batch_id} écrit avec succès!")
    else:
        logger.info(f"⏭️ Batch {batch_id} vide, skip...")


def start_streaming(transformed_df):
    """
    Démarre le streaming avec foreachBatch pour écrire dans Cassandra
    """
    logger.info("🎬 Démarrage du streaming...")
    
    query = transformed_df \
        .writeStream \
        .foreachBatch(write_to_cassandra) \
        .outputMode("append") \
        .trigger(processingTime="30 seconds") \
        .start()
    
    logger.info("✅ Streaming démarré! En attente de données...")
    return query


def main():
    """
    Point d'entrée principal
    """
    logger.info("=" * 60)
    logger.info("🚀 DÉMARRAGE DU CRYPTO STREAM PROCESSOR")
    logger.info("=" * 60)
    
    try:
        # 1. Create Spark session
        spark = create_spark_session()
        
        # 2. Setup Cassandra schema
        create_cassandra_schema(spark)
        
        # 3. Read from Kafka
        kafka_df = read_from_kafka(spark)
        
        # 4. Parse and Transform
        transformed_df = parse_and_transform(kafka_df)
        
        # 5. Start streaming to Cassandra
        query = start_streaming(transformed_df)
        
        # Wait for termination
        query.awaitTermination()
        
    except KeyboardInterrupt:
        logger.info("⏹️ Arrêt demandé par l'utilisateur")
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        raise
    finally:
        logger.info("🔚 Fin du processeur")


if __name__ == "__main__":
    main()