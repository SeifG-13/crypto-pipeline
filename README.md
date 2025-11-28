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

## 🚀 Guide de Démarrage Rapide

### Prérequis

- **Docker Desktop** installé et lancé
- **Docker Compose** v2.0+
- **Minimum 8GB RAM** disponible
- **Ports libres**: 8080, 8081, 9090, 9091, 9092, 2181, 5432, 9042, 3000

---

### 🟢 DÉMARRER LE PROJET

#### Étape 1 : Lancer tous les services

```bash
cd crypto-pipeline
docker-compose up -d
```

#### Étape 2 : Attendre que tout soit prêt (~3-5 minutes)

```bash
# Vérifier le statut
docker-compose ps

# Ou suivre les logs
docker-compose logs -f
```

#### Étape 3 : Initialiser Cassandra

```bash
pip install cassandra-driver
python scripts/init_cassandra.py
```

#### Étape 4 : Configurer Airflow

1. Ouvrir http://localhost:8080 (admin/admin)
2. **Admin → Connections → + Add**
3. Remplir :
   - Connection Id: `postgres_crypto`
   - Connection Type: `Postgres`
   - Host: `postgres`
   - Schema: `crypto_db`
   - Login: `airflow`
   - Password: `airflow`
   - Port: `5432`
4. **Save**
5. **DAGs → crypto_pipeline → Toggle ON**

#### Étape 5 : Lancer Spark Streaming

```bash
docker exec -it spark-master bash

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 \
  /opt/spark-apps/crypto_stream_processor.py
```

#### Étape 6 : Accéder au Dashboard Grafana

Ouvrir http://localhost:3000 (admin/admin)

---

### 🔴 ARRÊTER LE PROJET

```bash
# Arrêt simple (garde les données)
docker-compose down

# Arrêt complet (supprime TOUTES les données)
docker-compose down -v

# Nettoyer les images Docker
docker system prune -a
```

---

## 🌐 Accès aux Interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8080 | admin / admin |
| **Grafana** | http://localhost:3000 | admin / admin |
| **Spark Master** | http://localhost:9090 | - |
| **Kafka UI** | http://localhost:8081 | - |
| **Prometheus** | http://localhost:9091 | - |

---

## 🧪 Tests

### 1. Tester l'API CoinGecko

```bash
pip install requests
python scripts/test_api.py
```

**Résultat attendu** :
```
✅ Succès! 3 cryptos récupérées:
🪙 Bitcoin (BTC) - $91,600.00
🪙 Ethereum (ETH) - $3,054.17
🪙 Cardano (ADA) - $0.43
```

### 2. Tester Kafka (Producer/Consumer)

```bash
pip install confluent-kafka
python scripts/test_kafka.py
```

Menu :
- `1` → Envoyer des messages (Producer)
- `2` → Recevoir des messages (Consumer)
- `3` → Test complet

### 3. Vérifier PostgreSQL

```bash
docker exec -it postgres psql -U airflow -d crypto_db -c \
  "SELECT coin_id, name, current_price FROM crypto_prices ORDER BY extracted_at DESC LIMIT 5;"
```

### 4. Vérifier Cassandra

```bash
docker exec -it cassandra cqlsh -e \
  "SELECT coin_id, name, current_price FROM crypto_analytics.crypto_prices LIMIT 5;"
```

### 5. Vérifier Kafka Topics

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 🔄 Flux de Données

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                              DATA FLOW                                           │
├──────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│  1️⃣ AIRFLOW (toutes les 5 min)                                                   │
│     └──▶ Appelle CoinGecko API                                                   │
│     └──▶ INSERT dans PostgreSQL (données brutes)                                 │
│     └──▶ PRODUCE vers Kafka topic "crypto_prices"                                │
│                                                                                  │
│  2️⃣ KAFKA                                                                        │
│     └──▶ Stocke les messages dans le topic                                       │
│     └──▶ Buffer entre Airflow et Spark                                           │
│                                                                                  │
│  3️⃣ SPARK STREAMING (continu)                                                    │
│     └──▶ CONSUME depuis Kafka                                                    │
│     └──▶ PARSE: JSON → DataFrame                                                 │
│     └──▶ TRANSFORM: Calcule métriques (volatilité, trend...)                     │
│     └──▶ WRITE vers Cassandra                                                    │
│                                                                                  │
│  4️⃣ GRAFANA                                                                      │
│     └──▶ Lit PostgreSQL (données historiques)                                    │
│     └──▶ Lit Prometheus (métriques Kafka)                                        │
│     └──▶ Affiche dashboard temps réel                                            │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Métriques Calculées par Spark

| Métrique | Formule | Description |
|----------|---------|-------------|
| `price_volatility` | (High - Low) / Price × 100 | Volatilité du prix sur 24h |
| `market_cap_category` | Basé sur market_cap | Large/Mid/Small/Micro Cap |
| `price_trend` | Basé sur change_24h | Bullish/Bearish/Strong |
| `volume_to_market_cap_ratio` | Volume / Market Cap | Ratio de liquidité |

---

## 🐛 Troubleshooting

| Problème | Solution |
|----------|----------|
| **Kafka ne démarre pas** | `docker-compose restart zookeeper kafka` |
| **"Keyspace does not exist"** | `python scripts/init_cassandra.py` |
| **DAG Airflow invisible** | `docker-compose restart airflow-scheduler` |
| **Grafana "No data"** | Vérifier que le DAG a tourné, ajuster Time range |
| **Spark connexion refused** | Attendre que Kafka soit healthy |
| **Port already in use** | `docker-compose down` puis relancer |

---

## 👨‍💻 Compétences Démontrées

Ce projet démontre la maîtrise de :

| Domaine | Technologies |
|---------|--------------|
| **Data Engineering** | Pipelines ETL, Data Streaming |
| **Big Data** | Kafka, Spark, Cassandra |
| **Orchestration** | Apache Airflow, DAGs |
| **Monitoring** | Prometheus, Grafana |
| **DevOps** | Docker, Docker Compose |
| **Databases** | PostgreSQL (SQL), Cassandra (NoSQL) |

---

## 📝 Pour le CV

> **Crypto Data Pipeline** - Projet Big Data
> 
> Pipeline temps réel de suivi des cryptomonnaies. Architecture complète avec :
> - **Airflow** pour l'orchestration ETL (extraction API CoinGecko)
> - **Kafka** pour le streaming de données
> - **Spark Streaming** pour le traitement temps réel
> - **PostgreSQL** et **Cassandra** pour le stockage
> - **Prometheus/Grafana** pour le monitoring et dashboards
> - Infrastructure containerisée avec **Docker Compose**

---

## 📄 Licence

Projet éducatif pour l'apprentissage Big Data / Data Engineering.