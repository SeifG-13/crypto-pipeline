"""
Crypto Pipeline DAG
===================
Ce DAG orchestre le pipeline de données crypto:
1. Extract: Récupère les données depuis l'API CoinGecko
2. Store: Sauvegarde les données brutes dans PostgreSQL  
3. Stream: Envoie les données vers Kafka pour le streaming
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import json
import logging

# Configuration
COINGECKO_API_URL = "https://api.coingecko.com/api/v3/coins/markets"
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "crypto_prices"

# Coins to track
COINS_TO_TRACK = ["bitcoin", "ethereum", "cardano", "solana", "polkadot", 
                  "dogecoin", "ripple", "litecoin", "chainlink", "avalanche-2"]

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'crypto_pipeline',
    default_args=default_args,
    description='Pipeline de données crypto: API -> PostgreSQL -> Kafka',
    schedule_interval=timedelta(minutes=5),  # Exécute toutes les 5 minutes
    catchup=False,
    tags=['crypto', 'pipeline', 'kafka'],
)


def extract_crypto_data(**context):
    """
    EXTRACT: Récupère les données depuis l'API CoinGecko
    """
    logging.info("🚀 Début de l'extraction des données crypto...")
    
    params = {
        'vs_currency': 'usd',
        'ids': ','.join(COINS_TO_TRACK),
        'order': 'market_cap_desc',
        'per_page': 100,
        'page': 1,
        'sparkline': 'false',
        'price_change_percentage': '24h'
    }
    
    try:
        response = requests.get(COINGECKO_API_URL, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        logging.info(f"✅ {len(data)} cryptos récupérées avec succès!")
        
        # Push data to XCom for next tasks
        context['ti'].xcom_push(key='crypto_data', value=data)
        
        return data
        
    except requests.exceptions.RequestException as e:
        logging.error(f"❌ Erreur lors de l'appel API: {e}")
        raise


def store_to_postgres(**context):
    """
    STORE: Sauvegarde les données dans PostgreSQL
    """
    logging.info("💾 Sauvegarde des données dans PostgreSQL...")
    
    # Get data from previous task
    ti = context['ti']
    crypto_data = ti.xcom_pull(key='crypto_data', task_ids='extract_crypto_data')
    
    if not crypto_data:
        logging.warning("⚠️ Pas de données à sauvegarder")
        return
    
    # Connect to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id='postgres_crypto')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    
    insert_query = """
        INSERT INTO crypto_prices (
            coin_id, symbol, name, current_price, market_cap, market_cap_rank,
            total_volume, high_24h, low_24h, price_change_24h, 
            price_change_percentage_24h, circulating_supply, total_supply,
            last_updated, extracted_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
    """
    
    inserted_count = 0
    for coin in crypto_data:
        try:
            cursor.execute(insert_query, (
                coin.get('id'),
                coin.get('symbol'),
                coin.get('name'),
                coin.get('current_price'),
                coin.get('market_cap'),
                coin.get('market_cap_rank'),
                coin.get('total_volume'),
                coin.get('high_24h'),
                coin.get('low_24h'),
                coin.get('price_change_24h'),
                coin.get('price_change_percentage_24h'),
                coin.get('circulating_supply'),
                coin.get('total_supply'),
                coin.get('last_updated'),
                datetime.utcnow()
            ))
            inserted_count += 1
        except Exception as e:
            logging.error(f"❌ Erreur insertion {coin.get('id')}: {e}")
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"✅ {inserted_count} enregistrements insérés dans PostgreSQL!")


def produce_to_kafka(**context):
    """
    STREAM: Envoie les données vers Kafka
    """
    from confluent_kafka import Producer
    import json
    
    logging.info("📨 Envoi des données vers Kafka...")
    
    # Get data from extract task
    ti = context['ti']
    crypto_data = ti.xcom_pull(key='crypto_data', task_ids='extract_crypto_data')
    
    if not crypto_data:
        logging.warning("⚠️ Pas de données à envoyer")
        return
    
    # Kafka producer configuration
    producer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'airflow-crypto-producer',
        'acks': 'all'
    }
    
    producer = Producer(producer_config)
    
    def delivery_callback(err, msg):
        if err:
            logging.error(f"❌ Échec livraison: {err}")
        else:
            logging.debug(f"✅ Message livré: {msg.topic()} [{msg.partition()}]")
    
    produced_count = 0
    for coin in crypto_data:
        try:
            # Add metadata
            message = {
                'coin_id': coin.get('id'),
                'symbol': coin.get('symbol'),
                'name': coin.get('name'),
                'current_price': coin.get('current_price'),
                'market_cap': coin.get('market_cap'),
                'market_cap_rank': coin.get('market_cap_rank'),
                'total_volume': coin.get('total_volume'),
                'high_24h': coin.get('high_24h'),
                'low_24h': coin.get('low_24h'),
                'price_change_24h': coin.get('price_change_24h'),
                'price_change_percentage_24h': coin.get('price_change_percentage_24h'),
                'circulating_supply': coin.get('circulating_supply'),
                'last_updated': coin.get('last_updated'),
                'processed_at': datetime.utcnow().isoformat()
            }
            
            producer.produce(
                topic=KAFKA_TOPIC,
                key=coin.get('id'),
                value=json.dumps(message),
                callback=delivery_callback
            )
            produced_count += 1
            
        except Exception as e:
            logging.error(f"❌ Erreur production Kafka pour {coin.get('id')}: {e}")
    
    # Wait for all messages to be delivered
    producer.flush(timeout=30)
    
    logging.info(f"✅ {produced_count} messages envoyés vers Kafka topic '{KAFKA_TOPIC}'!")


# ============== DEFINE TASKS ==============

extract_task = PythonOperator(
    task_id='extract_crypto_data',
    python_callable=extract_crypto_data,
    dag=dag,
)

store_task = PythonOperator(
    task_id='store_to_postgres',
    python_callable=store_to_postgres,
    dag=dag,
)

kafka_task = PythonOperator(
    task_id='produce_to_kafka',
    python_callable=produce_to_kafka,
    dag=dag,
)

# ============== DEFINE DEPENDENCIES ==============
# Extract -> Store to PostgreSQL
#        \-> Produce to Kafka

extract_task >> [store_task, kafka_task]