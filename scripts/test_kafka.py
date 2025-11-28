"""
Script de test pour Kafka
=========================
Teste la production et consommation de messages Kafka
"""

import json
import time
import threading
from datetime import datetime
from confluent_kafka import Producer, Consumer, KafkaError

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "crypto_prices"


def delivery_callback(err, msg):
    """Callback appelé après chaque livraison de message"""
    if err:
        print(f"❌ Échec livraison: {err}")
    else:
        print(f"✅ Message livré à {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


def test_producer():
    """Teste le producteur Kafka"""
    print("\n" + "=" * 60)
    print("📤 TEST DU PRODUCTEUR KAFKA")
    print("=" * 60)
    
    producer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'test-producer'
    }
    
    producer = Producer(producer_config)
    
    # Crée un message de test
    test_messages = [
        {
            "coin_id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 45000.50,
            "market_cap": 900000000000,
            "market_cap_rank": 1,
            "price_change_percentage_24h": 2.5,
            "processed_at": datetime.utcnow().isoformat()
        },
        {
            "coin_id": "ethereum",
            "symbol": "eth",
            "name": "Ethereum",
            "current_price": 2500.75,
            "market_cap": 300000000000,
            "market_cap_rank": 2,
            "price_change_percentage_24h": -1.2,
            "processed_at": datetime.utcnow().isoformat()
        }
    ]
    
    print(f"\n📨 Envoi de {len(test_messages)} messages vers '{KAFKA_TOPIC}'...\n")
    
    for msg in test_messages:
        producer.produce(
            topic=KAFKA_TOPIC,
            key=msg['coin_id'],
            value=json.dumps(msg),
            callback=delivery_callback
        )
    
    # Attend que tous les messages soient livrés
    producer.flush(timeout=10)
    print("\n✅ Tous les messages ont été envoyés!")


def test_consumer(timeout=30):
    """Teste le consommateur Kafka"""
    print("\n" + "=" * 60)
    print("📥 TEST DU CONSOMMATEUR KAFKA")
    print("=" * 60)
    
    consumer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'test-consumer-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    }
    
    consumer = Consumer(consumer_config)
    consumer.subscribe([KAFKA_TOPIC])
    
    print(f"\n👂 Écoute du topic '{KAFKA_TOPIC}' pendant {timeout} secondes...\n")
    
    start_time = time.time()
    messages_received = 0
    
    try:
        while time.time() - start_time < timeout:
            msg = consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"📍 Fin de partition {msg.partition()}")
                else:
                    print(f"❌ Erreur: {msg.error()}")
            else:
                messages_received += 1
                value = json.loads(msg.value().decode('utf-8'))
                print(f"""
┌─────────────────────────────────────────────
│ 📩 Message #{messages_received}
├─────────────────────────────────────────────
│ Topic:     {msg.topic()}
│ Partition: {msg.partition()}
│ Offset:    {msg.offset()}
│ Key:       {msg.key().decode('utf-8') if msg.key() else 'None'}
│ Données:   {value['name']} - ${value['current_price']:,.2f}
└─────────────────────────────────────────────
""")
                
    except KeyboardInterrupt:
        print("\n⏹️ Arrêt demandé")
    finally:
        consumer.close()
        print(f"\n📊 Total: {messages_received} messages reçus")


def main():
    """Menu principal de test"""
    print("""
╔══════════════════════════════════════════════════════════════╗
║              🧪 TEST KAFKA - CRYPTO PIPELINE                 ║
╠══════════════════════════════════════════════════════════════╣
║  1. Tester le Producer (envoyer des messages)                ║
║  2. Tester le Consumer (recevoir des messages)               ║
║  3. Test complet (Producer + Consumer)                       ║
║  q. Quitter                                                  ║
╚══════════════════════════════════════════════════════════════╝
""")
    
    choice = input("Choix: ").strip().lower()
    
    if choice == '1':
        test_producer()
    elif choice == '2':
        test_consumer()
    elif choice == '3':
        # Lance le consumer dans un thread séparé
        consumer_thread = threading.Thread(target=test_consumer, args=(15,))
        consumer_thread.start()
        time.sleep(2)  # Attend que le consumer démarre
        test_producer()
        consumer_thread.join()
    elif choice == 'q':
        print("👋 Au revoir!")
    else:
        print("❌ Choix invalide")


if __name__ == "__main__":
    main()