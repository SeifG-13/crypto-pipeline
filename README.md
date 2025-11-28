# 🚀 Crypto Data Pipeline - Real-Time Analytics

[![Docker](https://img.shields.io/badge/Docker-Ready-blue?logo=docker)](https://www.docker.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-7.4.0-orange?logo=apache-kafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-red?logo=apache-spark)](https://spark.apache.org/)
[![Grafana](https://img.shields.io/badge/Grafana-10.1.0-orange?logo=grafana)](https://grafana.com/)

Pipeline de données **temps réel** pour le suivi et l'analyse des prix des cryptomonnaies. Ce projet démontre une architecture Big Data complète avec ingestion, streaming, traitement et visualisation.

---

## 📊 Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                           CRYPTO DATA PIPELINE                                      │
├─────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                     │
│   ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    │
│   │CoinGecko │    │ Airflow  │    │PostgreSQL│    │  Kafka   │    │  Spark   │    │
│   │   API    │───▶│ (ETL)    │───▶│ (Store)  │───▶│ (Stream) │───▶│(Process) │    │
│   └──────────┘    └──────────┘    └──────────┘    └──────────┘    └────┬─────┘    │
│                                                         ▲                  │        │
│                                                         │                  ▼        │
│   ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    │
│   │ Grafana  │◀───│Prometheus│    │ Kafka UI │    │Zookeeper │    │Cassandra │    │
│   │(Dashboard│    │(Metrics) │    │(Monitor) │    │ (Coord)  │    │ (Store)  │    │
│   └──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘    │
│                                                                                     │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Stack Technique

| Composant | Technologie | Version | Port | Description |
|-----------|-------------|---------|------|-------------|
| **Source** | CoinGecko API | - | - | API gratuite de données crypto |
| **Orchestration** | Apache Airflow | 2.7.0 | 8080 | Scheduling et monitoring des jobs |
| **Storage SQL** | PostgreSQL | 15 | 5432 | Stockage des données brutes |
| **Message Broker** | Apache Kafka | 7.4.0 | 9092 | Streaming de données temps réel |
| **Coordination** | Zookeeper | 7.4.0 | 2181 | Coordination du cluster Kafka |
| **Processing** | Apache Spark | 3.5.3 | 9090 | Traitement distribué temps réel |
| **Storage NoSQL** | Cassandra | 4.1 | 9042 | Stockage time-series optimisé |
| **Metrics** | Prometheus | 2.47.0 | 9091 | Collecte des métriques |
| **Visualization** | Grafana | 10.1.0 | 3000 | Dashboards temps réel |
| **Kafka Monitor** | Kafka UI | latest | 8081 | Interface web pour Kafka |

---

## 📁 Structure du Projet

```
crypto-pipeline/
├── 📂 dags/
│   └── crypto_pipeline_dag.py      # DAG Airflow (orchestration)
├── 📂 spark/
│   └── crypto_stream_processor.py  # Job Spark Streaming
├── 📂 scripts/
│   ├── test_api.py                 # Test API CoinGecko
│   ├── test_kafka.py               # Test Kafka Producer/Consumer
│   └── init_cassandra.py           # Initialisation Cassandra
├── 📂 config/
│   ├── init-db.sql                 # Init PostgreSQL
│   ├── prometheus.yml              # Config Prometheus
│   └── 📂 grafana/
│       ├── 📂 provisioning/
│       │   ├── datasources/        # Sources de données Grafana
│       │   └── dashboards/         # Config dashboards
│       └── 📂 dashboards/
│           └── crypto-dashboard.json
├── 📂 jars/                        # JARs Spark (si nécessaire)
├── docker-compose.yml              # Configuration Docker
├── requirements.txt                # Dépendances Python
└── README.md                       # Ce fichier
```

---

## 🚀 Guide de Démarrage Complet

### Prérequis

- **Docker Desktop** installé et lancé
- **Docker Compose** v2.0+
- **Python 3.10+** (pour les scripts de test)
- **Minimum 8GB RAM** disponible
- **Ports libres**: 8080, 8081, 9090, 9091, 9092, 2181, 5432, 9042, 3000

---

## 🟢 DÉMARRER LE PROJET

### Étape 1 : Lancer tous les services Docker

```bash
cd crypto-pipeline
docker-compose up -d
```

### Étape 2 : Vérifier que tout est lancé (~3-5 minutes)

```bash
# Vérifier le statut de tous les containers
docker-compose ps

# Suivre les logs en temps réel (optionnel)
docker-compose logs -f
```

**Résultat attendu** (tous les services doivent être "running" ou "healthy") :
```
NAME                STATUS              PORTS
airflow-init        exited (0)          
airflow-scheduler   running (healthy)   
airflow-webserver   running (healthy)   0.0.0.0:8080->8080/tcp
cassandra           running (healthy)   0.0.0.0:9042->9042/tcp
grafana             running             0.0.0.0:3000->3000/tcp
kafka               running (healthy)   0.0.0.0:9092->9092/tcp
kafka-exporter      running             0.0.0.0:9308->9308/tcp
kafka-ui            running             0.0.0.0:8081->8080/tcp
postgres            running (healthy)   0.0.0.0:5432->5432/tcp
prometheus          running             0.0.0.0:9091->9090/tcp
spark-master        running             0.0.0.0:9090->8080/tcp
spark-worker        running             
zookeeper           running (healthy)   0.0.0.0:2181->2181/tcp
```

### Étape 3 : Initialiser Cassandra (IMPORTANT !)

```bash
# Entrer dans le container Cassandra
docker exec -it cassandra cqlsh
```

**Exécuter ces commandes CQL une par une :**

```sql
-- Créer le keyspace
CREATE KEYSPACE IF NOT EXISTS crypto_analytics
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Utiliser le keyspace
USE crypto_analytics;

-- Créer la table
CREATE TABLE IF NOT EXISTS crypto_prices (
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
) WITH CLUSTERING ORDER BY (processing_time DESC);

-- Vérifier que la table est créée
DESCRIBE TABLES;

-- Quitter
EXIT;
```

### Étape 4 : Configurer Airflow

1. Ouvrir http://localhost:8080
2. Login: `admin` / Password: `admin`
3. Aller dans **Admin → Connections**
4. Cliquer **+ Add a new record**
5. Remplir les champs :

| Champ | Valeur |
|-------|--------|
| Connection Id | `postgres_crypto` |
| Connection Type | `Postgres` |
| Host | `postgres` |
| Schema | `crypto_db` |
| Login | `airflow` |
| Password | `airflow` |
| Port | `5432` |

6. Cliquer **Save**
7. Aller dans **DAGs**
8. Trouver `crypto_pipeline` et cliquer sur le **Toggle** pour l'activer
9. Cliquer sur **▶ Trigger DAG** pour lancer manuellement une première fois

### Étape 5 : Lancer Spark Streaming

```bash
# Entrer dans le container Spark Master
docker exec -it spark-master bash

# Lancer le job Spark Streaming
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
  /opt/spark-apps/crypto_stream_processor.py
```

> ⚠️ **Note** : Le premier lancement peut prendre 2-3 minutes car Spark télécharge les dépendances.

### Étape 6 : Accéder aux Dashboards

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8080 | admin / admin |
| **Grafana** | http://localhost:3000 | admin / admin |
| **Spark Master** | http://localhost:9090 | - |
| **Kafka UI** | http://localhost:8081 | - |
| **Prometheus** | http://localhost:9091 | - |

---

## 🔴 ARRÊTER LE PROJET

```bash
# Arrêt simple (garde les données)
docker-compose down

# Arrêt complet (SUPPRIME TOUTES les données)
docker-compose down -v

# Nettoyer les images Docker (libère l'espace disque)
docker system prune -a
```

---

## 🧪 TESTS

### 1. Installer les dépendances Python (une seule fois)

```bash
pip install requests confluent-kafka cassandra-driver
```

### 2. Tester l'API CoinGecko

```bash
python scripts/test_api.py
```

**Résultat attendu** :
```
============================================================
🧪 TEST DE L'API COINGECKO
============================================================

📡 Appel de l'API...

✅ Succès! 3 cryptos récupérées:

╔══════════════════════════════════════════════════
║ 🪙  Bitcoin (BTC)
╠══════════════════════════════════════════════════
║ 💰 Prix:          $91,600.00
║ 📊 Market Cap:    $1,827,781,382,126
║ 📈 Rang:          #1
║ 📉 Change 24h:    0.23%
╚══════════════════════════════════════════════════
```

### 3. Tester Kafka (Producer/Consumer)

```bash
python scripts/test_kafka.py
```

**Menu** :
- `1` → Tester le Producer (envoyer des messages)
- `2` → Tester le Consumer (recevoir des messages)
- `3` → Test complet (Producer + Consumer)
- `q` → Quitter

**Résultat attendu pour l'option 1** :
```
============================================================
📤 TEST DU PRODUCTEUR KAFKA
============================================================

📨 Envoi de 2 messages vers 'crypto_prices'...

✅ Message livré à crypto_prices [0] @ offset 10
✅ Message livré à crypto_prices [0] @ offset 11

✅ Tous les messages ont été envoyés!
```

### 4. Vérifier PostgreSQL

```bash
docker exec -it postgres psql -U airflow -d crypto_db -c \
  "SELECT coin_id, name, current_price, extracted_at FROM crypto_prices ORDER BY extracted_at DESC LIMIT 5;"
```

**Résultat attendu** :
```
   coin_id   |   name   | current_price |        extracted_at        
-------------+----------+---------------+----------------------------
 bitcoin     | Bitcoin  |      91600.00 | 2024-11-28 10:35:00.123456
 ethereum    | Ethereum |       3054.17 | 2024-11-28 10:35:00.123456
 cardano     | Cardano  |          0.43 | 2024-11-28 10:35:00.123456
```

### 5. Vérifier Cassandra

```bash
docker exec -it cassandra cqlsh -e \
  "SELECT coin_id, name, current_price, processing_time FROM crypto_analytics.crypto_prices LIMIT 5;"
```

**Résultat attendu** :
```
 coin_id  | name     | current_price | processing_time
----------+----------+---------------+-----------------------------
 bitcoin  | Bitcoin  |       91600.0 | 2024-11-28 10:35:30.000+0000
 ethereum | Ethereum |        3054.2 | 2024-11-28 10:35:30.000+0000
```

### 6. Vérifier Kafka Topics

```bash
# Lister tous les topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Voir les messages dans un topic
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crypto_prices \
  --from-beginning \
  --max-messages 5
```

### 7. Vérifier Spark UI

1. Ouvrir http://localhost:9090
2. Vérifier qu'un **Worker** est connecté
3. Vérifier qu'une **Application** "CryptoStreamProcessor" est en cours

### 8. Vérifier Grafana Dashboard

1. Ouvrir http://localhost:3000 (admin/admin)
2. Aller dans **Dashboards → Crypto Pipeline**
3. Vérifier que les graphiques affichent des données
4. Ajuster le **Time Range** si nécessaire (Last 1 hour)

---

## 🔄 Flux de Données Détaillé

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                              DATA FLOW                                           │
├──────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  1️⃣ AIRFLOW (toutes les 5 min)                                                   │
│     │                                                                            │
│     ├──▶ Appelle CoinGecko API (10 cryptos)                                      │
│     ├──▶ INSERT dans PostgreSQL (données brutes)                                 │
│     └──▶ PRODUCE vers Kafka topic "crypto_prices"                                │
│                                                                                  │
│  2️⃣ KAFKA                                                                        │
│     │                                                                            │
│     ├──▶ Stocke les messages dans le topic                                       │
│     └──▶ Buffer entre Airflow et Spark                                           │
│                                                                                  │
│  3️⃣ SPARK STREAMING (continu)                                                    │
│     │                                                                            │
│     ├──▶ CONSUME depuis Kafka                                                    │
│     ├──▶ PARSE: JSON String → DataFrame structuré                                │
│     ├──▶ TRANSFORM: Calcule métriques (volatilité, trend, catégorie)             │
│     └──▶ WRITE vers Cassandra                                                    │
│                                                                                  │
│  4️⃣ GRAFANA                                                                      │
│     │                                                                            │
│     ├──▶ Lit PostgreSQL (données historiques)                                    │
│     ├──▶ Lit Prometheus (métriques Kafka)                                        │
│     └──▶ Affiche dashboard temps réel (refresh 5s)                               │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Métriques Calculées par Spark

| Métrique | Formule | Description |
|----------|---------|-------------|
| `price_volatility` | (High24h - Low24h) / Price × 100 | Volatilité du prix sur 24h |
| `market_cap_category` | Basé sur market_cap | Large Cap (>100B) / Mid Cap (>10B) / Small Cap (>1B) / Micro Cap |
| `price_trend` | Basé sur change_24h | Strong Bullish (>5%) / Bullish (>0%) / Bearish (>-5%) / Strong Bearish |
| `volume_to_market_cap_ratio` | Volume / Market Cap × 100 | Ratio de liquidité |

---

## 🐛 Troubleshooting

| Problème | Cause | Solution |
|----------|-------|----------|
| **Kafka ne démarre pas** | Zookeeper pas prêt | `docker-compose restart zookeeper kafka` |
| **"Keyspace does not exist"** | Cassandra non initialisé | Exécuter les commandes CQL (Étape 3) |
| **DAG Airflow invisible** | Erreur de syntaxe | `docker-compose logs airflow-scheduler` |
| **Grafana "No data"** | DAG pas encore exécuté | Trigger le DAG manuellement, ajuster Time range |
| **Spark "Connection refused"** | Kafka pas prêt | Attendre que Kafka soit healthy |
| **Port already in use** | Container zombie | `docker-compose down` puis relancer |
| **Spark packages download lent** | Premier lancement | Attendre 2-3 minutes, c'est normal |
| **Airflow "Connection not found"** | Connexion pas créée | Créer la connexion postgres_crypto (Étape 4) |

### Commandes de Debug Utiles

```bash
# Voir les logs d'un service spécifique
docker-compose logs -f kafka
docker-compose logs -f spark-master
docker-compose logs -f airflow-scheduler

# Redémarrer un service
docker-compose restart kafka
docker-compose restart spark-master

# Vérifier l'état de santé des containers
docker-compose ps

# Entrer dans un container pour debug
docker exec -it kafka bash
docker exec -it spark-master bash
docker exec -it cassandra bash
```

---

## 👨‍💻 Compétences Démontrées

Ce projet démontre la maîtrise de :

| Domaine | Technologies |
|---------|--------------|
| **Data Engineering** | Pipelines ETL, Data Streaming, Data Lakes |
| **Big Data** | Apache Kafka, Apache Spark, Cassandra |
| **Orchestration** | Apache Airflow, DAGs, Scheduling |
| **Monitoring** | Prometheus, Grafana, Alerting |
| **DevOps** | Docker, Docker Compose, Infrastructure as Code |
| **Databases** | PostgreSQL (SQL), Cassandra (NoSQL) |
| **Programming** | Python, SQL, CQL |

---

## 📝 Pour le CV

### Version Courte
> **Crypto Data Pipeline** - Pipeline temps réel de données crypto avec Airflow, Kafka, Spark Streaming, PostgreSQL, Cassandra et Grafana. Infrastructure containerisée avec Docker Compose.

### Version Détaillée
> **Crypto Data Pipeline** - Projet Big Data
> 
> Conception et implémentation d'un pipeline de données temps réel pour le suivi des cryptomonnaies :
> - **Ingestion** : Apache Airflow pour l'orchestration ETL, extraction depuis l'API CoinGecko
> - **Streaming** : Apache Kafka pour le découplage et le buffering des messages
> - **Processing** : Apache Spark Streaming pour le traitement temps réel et le calcul de métriques
> - **Storage** : PostgreSQL (données brutes) et Cassandra (données enrichies, time-series)
> - **Monitoring** : Prometheus pour les métriques, Grafana pour les dashboards temps réel
> - **Infrastructure** : Docker Compose pour le déploiement containerisé (13 services)
>
> Technologies : Python, Apache Kafka, Apache Spark, Cassandra, PostgreSQL, Apache Airflow, Prometheus, Grafana, Docker

---

## 📄 Licence

Projet éducatif pour l'apprentissage Big Data / Data Engineering.

---

## 🔗 Liens Utiles

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Cassandra Documentation](https://cassandra.apache.org/doc/latest/)
- [Grafana Documentation](https://grafana.com/docs/)
- [CoinGecko API](https://www.coingecko.com/en/api/documentation)