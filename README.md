# Plateforme Big Data — SaaS Multi-Tenant (EMSI 5IIR — IASD)

Pipeline Big Data complet de bout en bout (**Batch**, **Structured Streaming**, **Lakehouse Médaillon / Delta Lake** et **Traitement de Graphes**) déployé localement via **Docker Compose** avec **Apache Spark 3.5.1**, **Apache Kafka 3.7.0 (KRaft)** et **MinIO (stockage objet S3)**.

> **Module :** Écosystème Big Data 2 — EMSI 5e Année IIR (Option IASD)

---

## 1. Architecture Globale

Toute l'infrastructure est conteneurisée dans **6 services Linux** connectés sur un réseau Docker privé (`saas-bigdata-net`), garantissant les mêmes versions de Java, Scala, Spark et Python entre le Driver et les Executors.

```text
                    ┌──────────────────────────────────────────┐
                    │         saas-jupyter (Driver)            │
                    │   JupyterLab (:8888) | Spark UI (:4040)  │
                    │  Volumes: ./data, ./notebooks, ./scala   │
                    └────────────────────┬─────────────────────┘
                                         │ spark://spark-master:7077
                    ┌────────────────────▼─────────────────────┐
                    │       saas-spark-master (:8080)          │
                    └───────────┬──────────────────┬───────────┘
                                │                  │
               ┌────────────────▼───┐          ┌───▼────────────────┐
               │ saas-spark-worker-1│          │ saas-spark-worker-2│
               │ 2 Cores | 2 GiB RAM│          │ 2 Cores | 2 GiB RAM│
               │      (:8081)       │          │      (:8082)       │
               └─────────┬──────────┘          └──────────┬─────────┘
                         │    S3A (s3a://lake/...)        │
             ┌───────────▼────────────────────────────────▼───────────┐
             │           saas-minio (Data Lake S3 local)              │
             │       API (:9000) | Console Web (:9001)                │
             │   Bucket lake: bronze/ | silver/ | gold/ | checkpoints/│
             └───────────────────────────▲────────────────────────────┘
                                         │
             ┌───────────────────────────┴────────────────────────────┐
             │        saas-kafka (Apache Kafka 3.7.0 — KRaft)         │
             │   Interne (:9092) | Hôte (:29092) | Topic: orders (3p) │
             └────────────────────────────────────────────────────────┘
```

### Services & Ports

| Conteneur | Rôle | Image / Base | Ports | Ressources / Détails |
| :--- | :--- | :--- | :--- | :--- |
| **`saas-spark-master`** | Cluster Manager | `Dockerfile.spark` (`apache/spark:3.5.1`) | `7077`, `8080` | Coordonne les Workers et reçoit les jobs Spark |
| **`saas-spark-worker-1`** | Nœud de calcul 1 | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8081` | 2 cœurs CPU, 2 GiB RAM (Executor JVM) |
| **`saas-spark-worker-2`** | Nœud de calcul 2 | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8082` | 2 cœurs CPU, 2 GiB RAM (`defaultParallelism = 4`) |
| **`saas-jupyter`** | Client / Spark Driver | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8888`, `4040` | JupyterLab 4.1.6, PySpark 3.5.1, Delta Spark 3.2.0, Kafka, NetworkX |
| **`saas-kafka`** | Message Broker | `apache/kafka:3.7.0` | `9092`, `29092` | Mode KRaft (sans ZooKeeper), topic `orders` (3 partitions) |
| **`saas-minio`** | Data Lake S3 | `minio/minio:latest` | `9000`, `9001` | Stockage objet partagé (`minioadmin` / `minioadmin`), bucket `lake` |

---

## 2. Structure du Dépôt

```text
Bigdata_Projet/
├── Dockerfile.spark                # Image Spark 3.5.1 + PySpark, JupyterLab, Kafka, Delta, NetworkX
├── docker-compose.yml              # Orchestration des 6 conteneurs + réseau saas-bigdata-net
├── data/
│   ├── producer.py                 # Générateur synthétique (mode batch JSONL + mode streaming Kafka)
│   └── restaurants.json            # Référentiel statique de 200 restaurants (6 villes, 8 catégories)
├── notebooks/
│   ├── 01_part1_cluster.ipynb      # Partie 1 : Vérification cluster & parallélisme
│   ├── 02_part2_rdd.ipynb          # Partie 2 : Spark Core (RDD), lignage & DAG
│   └── 03_part3_sql_df.ipynb       # Partie 3 : Spark SQL, DataFrames, Catalyst & Silver Parquet
├── scala/                          # Scripts Scala GraphX (Jalon 3 — Partie 6)
├── .gitignore
└── README.md
```

---

## 3. Architecture Médaillon (MinIO Data Lake)

MinIO remplace HDFS en fournissant un stockage objet S3 partagé entre tous les Workers via le connecteur Hadoop **S3A** (`s3a://lake/...`).

| Couche | Chemin MinIO (`s3a://lake/...`) | Format | Rôle |
| :--- | :--- | :--- | :--- |
| **Bronze (Brut)** | `bronze/history/orders_history.jsonl`<br>`bronze/ref/restaurants.json`<br>`bronze/orders_raw/` | JSON / JSONL | Données sources intactes (50 000 commandes historiques, 200 restaurants et flux brut Kafka) |
| **Silver (Nettoyé)** | `silver/orders_history/city=<ville>/` | Parquet (Snappy) | Données typées (`StructType`), enrichies avec les restaurants, classées par distance et partitionnées par ville |
| **Gold (Métier)** | `gold/kpi_city_10min/`<br>`gold/graph_analysis/` | Delta Lake / Parquet | Indicateurs métier agrégés temps réel et métriques d'analyse de graphes |
| **Checkpoints** | `checkpoints/` | Métadonnées Spark | Sauvegarde des offsets Kafka et de l'état streaming (tolérance aux pannes / Exactly-Once) |

---

## 4. Installation & Démarrage Pas à Pas

### Prérequis
- **Docker Desktop** (avec WSL2 sous Windows) — minimum 6 Go RAM recommandés
- **Git**

### Étape 1 — Cloner le dépôt et lancer la stack Docker
```bash
git clone <URL_DU_REPO>
cd Bigdata_Projet
docker compose up -d --build
```

Vérifier que les **6 conteneurs** sont en état `Up` :
```bash
docker ps
```

### Étape 2 — Initialiser le bucket MinIO (`lake`)
```bash
docker run --rm --network saas-bigdata-net \
  -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 \
  cgr.dev/chainguard/minio-client:latest mb --ignore-existing local/lake
```

### Étape 3 — Créer le topic Kafka (`orders`, 3 partitions)
```bash
docker exec saas-kafka /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server kafka:9092
```

### Étape 4 — Générer le jeu de données historique (50 000 commandes) et le charger en Bronze
Le script `data/producer.py` génère 50 000 commandes (dont ~5 % d'événements en retard jusqu'à 15 min et ~2 % de doublons) ainsi que `data/restaurants.json` (200 restaurants) :

```bash
docker exec saas-jupyter python3 /opt/spark/work-dir/data/producer.py --mode file --n 50000
```

Déposer les fichiers dans la couche **Bronze** de MinIO (Linux/macOS : remplacer `${PWD}` par `$(pwd)`) :
```powershell
docker run --rm --network saas-bigdata-net -v "${PWD}\data:/data" -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl

docker run --rm --network saas-bigdata-net -v "${PWD}\data:/data" -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest cp /data/restaurants.json local/lake/bronze/ref/restaurants.json
```

### Étape 5 — Accéder aux interfaces Web
- **JupyterLab :** `http://localhost:8888`
- **Spark Master UI :** `http://localhost:8080`
- **Spark Application UI (quand un notebook tourne) :** `http://localhost:4040`
- **MinIO Console :** `http://localhost:9001` (identifiants : `minioadmin` / `minioadmin`)

> **Important :** Exécuter `spark.stop()` à la fin de chaque notebook pour libérer les 4 cœurs du cluster avant de lancer le notebook suivant.

---

## 5. Résultats & Benchmarks Validés (Jalon 1)

### Partie 1 — Vérification Cluster (`notebooks/01_part1_cluster.ipynb`)
- **Spark Version :** `3.5.1` connecté à `spark://spark-master:7077`
- **Workers actifs :** 2 (`ALIVE`), **4 cœurs** et **4.0 GiB RAM** au total (`defaultParallelism = 4`)

### Partie 2 — Spark Core RDD (`notebooks/02_part2_rdd.ipynb`)
- **Volume lu depuis MinIO (`s3a://`) :** `50 000` commandes totales, dont `24 910` commandes livrées (`DELIVERED`)
- **Chiffre d'affaires & panier moyen en un seul passage** via `reduceByKey` sur tuples `(montant, 1)` :
  - **1er :** Casablanca — `755 367.88 MAD` (`4 237` commandes, panier moyen `178.28 MAD`)
  - **2e :** Rabat — `744 895.62 MAD` (`4 243` commandes, panier moyen `175.56 MAD`)
  - **3e :** Fes — `742 031.78 MAD` (`4 181` commandes, panier moyen `177.48 MAD`)
- **Top 5 restaurants (`DELIVERED`) :** `R-087` (149), `R-073` (146), `R-098` (146), `R-007` (145), `R-122` (144)
- **Analyse du DAG & Lignage (`toDebugString()`) :** 2 stages séparés par le Shuffle `reduceByKey` — seulement **549 octets** shufflés sur le réseau pour **11.8 MiB** lus grâce à la pré-agrégation locale.

### Partie 3 — Spark SQL, DataFrames & Catalyst (`notebooks/03_part3_sql_df.ipynb`)
- **Schémas explicites (`StructType`)** sans `inferSchema`
- **Optimisations Catalyst vérifiées dans `explain(True)` :**
  - *Predicate Pushdown* (`status = 'DELIVERED'` poussé avant la jointure)
  - *Column Pruning* (lecture limitée aux colonnes utiles)
  - *BroadcastHashJoin* sur `restaurants.json` (`27.6 KiB` diffusés en `60–81 ms`, zéro shuffle sur la table des commandes)
  - *WholeStageCodegen* (Tungsten) & *Adaptive Query Execution (AQE)*

| Benchmark | Résultat mesuré | Analyse technique |
| :--- | :--- | :--- |
| **RDD vs. Spark SQL (CA / ville)** | `0.642 s` (RDD) vs. `~0.4 s` (SQL warm) | DataFrame API et Spark SQL génèrent le même plan optimisé Catalyst/Tungsten |
| **Python UDF vs. Natif (`when/otherwise`)** | `1.176 s` (UDF) vs. `0.461 s` (Natif) | Le natif est **2.55× plus rapide** (la UDF insère `BatchEvalPython`, cassant `WholeStageCodegen`) |
| **Compression Bronze JSON → Silver Parquet** | `11.8 MiB` → `1 445.1 KiB` (**~8.2×**) | Stockage colonnaire Snappy partitionné en 6 dossiers Hive-style (`city=Agadir` … `city=Tanger`) |

---

## 6. Feuille de Route du Projet

- [x] **Jalon 1 — Partie 1 :** Déploiement Docker (6 conteneurs), MinIO, Kafka et vérification cluster (`01_part1_cluster.ipynb`)
- [x] **Jalon 1 — Partie 2 :** Spark Core RDD, CA/panier moyen, Top 5, lignage et DAG (`02_part2_rdd.ipynb`)
- [x] **Jalon 1 — Partie 3 :** Spark SQL, DataFrames, Catalyst `BroadcastHashJoin`, UDF vs. natif et Silver Parquet (`03_part3_sql_df.ipynb`)
- [ ] **Jalon 2 — Partie 4 :** Kafka & Structured Streaming (fenêtres de 10 min, modes `append`/`complete`/`update`, watermark 10 min, déduplication)
- [ ] **Jalon 2 — Partie 5 :** Architecture Médaillon complète, table Gold **Delta Lake** (`DESCRIBE HISTORY`) et preuve de reprise **Exactly-Once** après panne
- [ ] **Jalon 3 — Partie 6 :** Analyse de graphes avec **GraphFrames (PySpark)** et **GraphX (Scala)** (degrés, composantes connexes, PageRank, export Gold & visualisation)