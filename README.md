# Plateforme Big Data — SaaS Multi-Tenant (Livraison Maroc)

Pipeline Big Data de bout en bout (**Batch**, **Structured Streaming**, **Lakehouse Médaillon / Delta Lake** et **Traitement de Graphes**) déployé via **Docker Compose** avec **Apache Spark 3.5.1**, **Apache Kafka 3.7.0 (KRaft)**, **Delta Lake 3.2.0** et **MinIO (S3)**.
> **Binôme :** Mohamed Gharbaoui & Youssef Rahahli  
---

## 1. Démarrage Rapide (Quick Start) & Guide de Test

### Prérequis
- **Docker Desktop** (avec WSL2 sous Windows) — 6 Go RAM recommandés
- **Git**

### Étape 1 — Cloner le projet et démarrer les 6 conteneurs
```bash
git clone [https://github.com/jetskos/Projet_SaaS_Multi-Tenant.git](https://github.com/jetskos/Projet_SaaS_Multi-Tenant.git)
cd Projet_SaaS_Multi-Tenant
docker compose up -d --build
docker ps   # Vérifier que les 6 conteneurs saas-* sont en état "Up"
```

### Étape 2 — Initialiser MinIO (`lake`), Kafka (`orders`) et les données Batch
```bash
# 1. Créer le bucket MinIO "lake"
docker run --rm --network saas-bigdata-net \
  -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 \
  cgr.dev/chainguard/minio-client:latest mb --ignore-existing local/lake

# 2. Créer le topic Kafka "orders" (3 partitions)
docker exec saas-kafka /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists --topic orders --partitions 3 \
  --replication-factor 1 --bootstrap-server kafka:9092

# 3. Générer l'historique (50 000 commandes + 200 restaurants)
docker exec saas-jupyter python3 /opt/spark/work-dir/data/producer.py --mode file --n 50000
```

Déposer les fichiers dans la couche **Bronze** de MinIO *(Linux/macOS : remplacer `${PWD}\data` par `$(pwd)/data`)* :
```powershell
docker run --rm --network saas-bigdata-net -v "${PWD}\data:/data" -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl

docker run --rm --network saas-bigdata-net -v "${PWD}\data:/data" -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest cp /data/restaurants.json local/lake/bronze/ref/restaurants.json
```

### Étape 3 — Interfaces Web d'exploitation & monitoring

| Interface | URL | Identifiants / Usage |
| :--- | :--- | :--- |
| **JupyterLab (Notebooks)** | `http://localhost:8888` | Exécution des Parties 1 à 6 (sans mot de passe) |
| **Spark Master UI** | `http://localhost:8080` | Suivi des 2 Workers, 4 cœurs CPU et applications actives |
| **Spark Application UI** | `http://localhost:4040` | DAGs, Stages, Shuffle, SQL Catalyst et Structured Streaming *(actif pendant un job)* |
| **MinIO Console (S3)** | `http://localhost:9001` | `minioadmin` / `minioadmin` — Exploration Bronze / Silver / Gold / Checkpoints |

### Étape 4 — Comment exploiter et tester chaque partie

> **Règle d'or :** Toujours exécuter `spark.stop()` à la fin d'un notebook avant d'ouvrir le suivant afin de libérer les **4 cœurs** du cluster Spark.

1. **Jalon 1 — Batch (Parties 1 à 3) :**
   Exécuter dans JupyterLab dans l'ordre :
   - `notebooks/01_part1_cluster.ipynb` → vérifie les 2 Workers et `defaultParallelism = 4`.
   - `notebooks/02_part2_rdd.ipynb` → calcule les KPIs RDD, le Top 5 et affiche le lignage (`toDebugString`).
   - `notebooks/03_part3_sql_df.ipynb` → compare RDD/DF/SQL, inspecte Catalyst (`explain(True)`), benchmark UDF vs natif et génère **Silver Parquet** (`s3a://lake/silver/orders_history/`).

2. **Jalon 2 — Streaming Kafka & Delta Lake (Parties 4 & 5) :**
   Lancer d'abord le producteur Kafka temps réel (`20 events/s`, ~5 % en retard jusqu'à 15 min, ~2 % de doublons) dans un terminal dédié :
   ```bash
   docker exec -it saas-jupyter python3 /opt/spark/work-dir/data/producer.py \
     --mode kafka --rate 20 --topic orders --bootstrap-server kafka:9092
   ```
   Puis exécuter dans JupyterLab :
   - `notebooks/04_part4_streaming.ipynb` → archive le flux brut en Bronze JSON, calcule les KPIs fenêtrés 10 min en direct et exécute la preuve **Watermark 10 min + Déduplication**.
   - `notebooks/05_part5_lakehouse_delta.ipynb` → écrit les KPIs en **Gold Delta Lake**, affiche `DESCRIBE HISTORY` + Time Travel (`versionAsOf`) et lance la preuve **Crash / Restart Exactly-Once** (0 doublon).
   *(Arrêter ensuite le producteur avec `Ctrl + C`.)*

3. **Jalon 3 — Analyse de Graphes (Partie 6 : PySpark GraphFrames & Scala GraphX) :**
   Installer les dépendances Python de visualisation/graphe dans `saas-jupyter` (une seule fois) :
   ```bash
   docker exec saas-jupyter pip install -q graphframes matplotlib networkx
   ```
   - Exécuter `notebooks/06_part6_graphs.ipynb` (Degrés, Composantes Connexes, PageRank, export Gold `s3a://lake/gold/graph_analysis/` et graphique `data/graph_rabat_network.png`) puis `spark.stop()`.
   - Lancer la validation croisée **GraphX en Scala** sur le cluster :
     ```bash
     docker exec saas-jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 \
       --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
       --conf spark.sql.shuffle.partitions=4 \
       --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
       --conf spark.hadoop.fs.s3a.access.key=minioadmin \
       --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
       --conf spark.hadoop.fs.s3a.path.style.access=true \
       --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
       --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
       -i /opt/spark/work-dir/scala/graphx_analysis.scala
     ```

---

## 2. Architecture Globale

L'infrastructure regroupe **6 conteneurs Linux** sur un réseau Docker privé (`saas-bigdata-net`), garantissant des versions identiques de Java, Scala, Spark et Python entre le Driver et les Executors.

```mermaid
flowchart TB
    J["saas-jupyter (Spark Driver)<br/>JupyterLab :8888 | Spark UI :4040"]
    M["saas-spark-master<br/>Cluster :7077 | Web UI :8080"]
    W1["saas-spark-worker-1<br/>2 Cores | 2 GiB RAM (:8081)"]
    W2["saas-spark-worker-2<br/>2 Cores | 2 GiB RAM (:8082)"]
    S3[("saas-minio (Data Lake S3)<br/>API :9000 | Console :9001<br/>Bucket lake: bronze / silver / gold / checkpoints")]
    K[["saas-kafka (Kafka 3.7.0 KRaft)<br/>Interne :9092 | Hôte :29092<br/>Topic: orders (3 partitions)"]]

    J -->|"spark://spark-master:7077"| M
    M --> W1
    M --> W2
    W1 <-->|"S3A (s3a://lake/...)"| S3
    W2 <-->|"S3A (s3a://lake/...)"| S3
    K -->|"Structured Streaming"| W1
    K -->|"Structured Streaming"| W2
```

### Services & Ports

| Conteneur | Rôle | Image / Base | Ports | Ressources / Détails |
| :--- | :--- | :--- | :--- | :--- |
| **`saas-spark-master`** | Cluster Manager | `Dockerfile.spark` (`apache/spark:3.5.1`) | `7077`, `8080` | Coordonne les Workers et reçoit les jobs Spark |
| **`saas-spark-worker-1`** | Nœud de calcul 1 | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8081` | 2 cœurs CPU, 2 GiB RAM (Executor JVM) |
| **`saas-spark-worker-2`** | Nœud de calcul 2 | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8082` | 2 cœurs CPU, 2 GiB RAM (`defaultParallelism = 4`) |
| **`saas-jupyter`** | Client / Spark Driver | `Dockerfile.spark` (`apache/spark:3.5.1`) | `8888`, `4040` | JupyterLab, PySpark 3.5.1, Delta Lake 3.2.0, GraphFrames, Kafka, NetworkX, Spark Shell Scala |
| **`saas-kafka`** | Message Broker | `apache/kafka:3.7.0` | `9092`, `29092` | Mode KRaft (sans ZooKeeper), topic `orders` (3 partitions) |
| **`saas-minio`** | Data Lake S3 | `minio/minio:latest` | `9000`, `9001` | Stockage objet partagé (`minioadmin` / `minioadmin`), bucket `lake` |

---

## 3. Structure du Dépôt

```text
Projet_SaaS_Multi-Tenant/
├── Dockerfile.spark                     # Image Spark 3.5.1 + PySpark, JupyterLab, Kafka, Delta
├── docker-compose.yml                   # Orchestration des 6 conteneurs + réseau saas-bigdata-net
├── data/
│   ├── producer.py                      # Générateur synthétique (mode batch JSONL + mode streaming Kafka)
│   ├── restaurants.json                 # Référentiel statique de 200 restaurants (6 villes, 8 catégories)
│   ├── orders_history.jsonl             # Historique batch (50 000 commandes)
│   └── graph_rabat_network.png          # Visualisation réseau Livreurs <-> Restaurants (Rabat)
├── notebooks/
│   ├── 01_part1_cluster.ipynb           # Partie 1 : Vérification cluster & parallélisme
│   ├── 02_part2_rdd.ipynb               # Partie 2 : Spark Core (RDD), lignage & DAG
│   ├── 03_part3_sql_df.ipynb            # Partie 3 : Spark SQL, DataFrames, Catalyst & Silver Parquet
│   ├── 04_part4_streaming.ipynb         # Partie 4 : Kafka, Structured Streaming, Watermark & Déduplication
│   ├── 05_part5_lakehouse_delta.ipynb   # Partie 5 : Gold Delta Lake, DESCRIBE HISTORY, Time Travel & Exactly-Once
│   └── 06_part6_graphs.ipynb            # Partie 6 : GraphFrames (Degrés, Composantes Connexes, PageRank, Gold)
├── scala/
│   └── graphx_analysis.scala            # Partie 6 : Validation croisée GraphX en Scala
├── .gitignore
└── README.md
```

---

## 4. Architecture Médaillon (MinIO Data Lake)

MinIO remplace HDFS en fournissant un stockage objet S3 partagé entre tous les Workers via le connecteur Hadoop **S3A** (`s3a://lake/...`).

| Couche | Chemin MinIO (`s3a://lake/...`) | Format | Rôle |
| :--- | :--- | :--- | :--- |
| **Bronze (Brut)** | `bronze/history/orders_history.jsonl`<br>`bronze/ref/restaurants.json`<br>`bronze/orders_raw/` | JSON / JSONL | Données sources intactes (50 000 commandes batch, 200 restaurants et archive brute du flux Kafka) |
| **Silver (Nettoyé)** | `silver/orders_history/city=<ville>/`<br>`silver/orders_stream_delta/` | Parquet (Snappy)<br>Delta Lake | Historique typé (`StructType`), enrichi et partitionné par ville ; flux Kafka persisté en Delta Lake avec garantie Exactly-Once |
| **Gold (Métier)** | `gold/kpi_city_10min/`<br>`gold/graph_analysis/` | Delta Lake (`_delta_log/`)<br>Parquet | Indicateurs métier fenêtrés temps réel (ACID + Time Travel) et métriques de graphes (PageRank, composantes, degrés) |
| **Checkpoints** | `checkpoints/bronze_orders_raw/`<br>`checkpoints/gold_kpi_city_10min/`<br>`checkpoints/silver_orders_stream/`<br>`checkpoints/graphframes/` | Métadonnées Spark | Sauvegarde des offsets Kafka, de l'état streaming (tolérance aux pannes / reprise Exactly-Once) et des graphes itératifs |

---

## 5. Résultats & Benchmarks Validés (Parties 1 à 6)

### Jalon 1 — Cluster & Traitement Batch (Parties 1 à 3)

- **Partie 1 — Cluster (`01_part1_cluster.ipynb`) :** Spark `3.5.1` connecté à `spark://spark-master:7077`, **2 Workers ALIVE**, **4 cœurs** et **4.0 GiB RAM** (`defaultParallelism = 4`).
- **Partie 2 — Spark Core RDD (`02_part2_rdd.ipynb`) :**
  - `50 000` commandes lues depuis MinIO, dont `24 910` `DELIVERED`.
  - CA & panier moyen calculés en un seul passage via `reduceByKey` (`0.642 s`) :
    - **1er :** Casablanca — `755 367.88 MAD` (`4 237` commandes, panier moyen `178.28 MAD`)
    - **2e :** Rabat — `744 895.62 MAD` (`4 243` commandes, panier moyen `175.56 MAD`)
    - **3e :** Fes — `742 031.78 MAD` (`4 181` commandes, panier moyen `177.48 MAD`)
  - **Top 5 restaurants (`DELIVERED`) :** `R-087` (149), `R-073` (146), `R-098` (146), `R-007` (145), `R-122` (144).
  - **Lignage (`toDebugString()`) :** 2 stages séparés par le Shuffle `reduceByKey` — seulement **549 octets** shufflés pour **11.8 MiB** lus grâce à la pré-agrégation locale.
- **Partie 3 — Spark SQL, DataFrames & Catalyst (`03_part3_sql_df.ipynb`) :**
  - Schémas explicites (`StructType`) sans `inferSchema`.
  - Optimisations Catalyst prouvées via `explain(True)` : *Predicate Pushdown*, *Column Pruning*, *BroadcastHashJoin* sur `restaurants.json` (`27.6 KiB`, zéro shuffle sur `orders`), *WholeStageCodegen* et *AQE*.

| Benchmark (Batch) | Résultat mesuré | Analyse technique |
| :--- | :--- | :--- |
| **RDD vs. Spark SQL (CA / ville)** | `0.642 s` (RDD) vs. `0.543 s` (SQL warm) | DataFrame API et Spark SQL génèrent le même plan optimisé Catalyst/Tungsten |
| **Python UDF vs. Natif (`when/otherwise`)** | `1.176 s` (UDF) vs. `0.461 s` (Natif) | Le natif est **2.55× plus rapide** (la UDF insère `BatchEvalPython`, cassant `WholeStageCodegen`) |
| **Compression Bronze JSON → Silver Parquet** | `11.8 MiB` → `1 445.1 KiB` (**~8.2×**) | Stockage colonnaire Snappy partitionné en 6 dossiers Hive-style (`city=Agadir` … `city=Tanger`) |

---

### Jalon 2 — Streaming Kafka, Lakehouse Delta & Tolérance aux Pannes (Parties 4 & 5)

- **Partie 4 — Kafka & Structured Streaming (`04_part4_streaming.ipynb`) :**
  - **Ingestion Bronze (`append`) :** flux temps réel (`20 events/s`) archivé en continu dans `s3a://lake/bronze/orders_raw/` (ex. Batch 80 à `23.8 rows/s`, fichiers JSON `22–62 KiB` + `_spark_metadata`).
  - **KPIs fenêtrés 10 min (`complete`) :** suivi temps réel par ville du CA, nombre de commandes, panier moyen et taux d'annulation (ex. fenêtre `11:40–11:50` : Rabat `6 017.60 MAD` / 66 commandes, Agadir `5 744.47 MAD`, Fes `5 673.86 MAD`), avec prise en charge automatique des événements tardifs dans la fenêtre précédente (`11:30–11:40`).
  - **Preuve Watermark 10 min & Déduplication :** test contrôlé confirmant **`DroppedByWatermark=1`** dès que le watermark dépasse la fenêtre, rejet total de l'événement tardif de `999.0 MAD` (18 min de retard) et conservation unique de la commande dupliquée `ORD-TEST-1`.

- **Partie 5 — Lakehouse Delta Lake & Reprise Exactly-Once (`05_part5_lakehouse_delta.ipynb`) :**
  - **Table Gold Delta (`s3a://lake/gold/kpi_city_10min/`) :** écriture streaming en mode `complete` avec journal ACID `_delta_log/` vérifié dans MinIO (ex. fenêtre `05:00–05:10` : Casablanca `10 005.93 MAD`, Agadir `9 810.12 MAD`, Fes `9 756.17 MAD`).
  - **Audit ACID & Time Travel (`DESCRIBE HISTORY` / `versionAsOf`) :** 4 commits atomiques `STREAMING UPDATE` (`v0 → v3`) ; Time Travel prouvant l'évolution de **`1` commande (`v0`)** à **`558` commandes (`v3`)**.
  - **Preuve Crash & Restart (Exactly-Once) :** sur `s3a://lake/silver/orders_stream_delta/` avec checkpoint MinIO :

| Étape du test de panne | Résultat mesuré | Interprétation |
| :--- | :--- | :--- |
| **Run 1 (avant panne simulée)** | `232` lignes commitées (`v0 → v3`) | Interruption volontaire (`TaskKilled` proprement avortée par Delta sans corruption) |
| **Indisponibilité (10 s)** | Producteur Kafka actif (`20 ev/s`) | ~200+ nouveaux messages accumulés dans les 3 partitions Kafka |
| **Run 2 (reprise sur checkpoint)** | **`832` lignes** (`+600` rattrapées, dont `305` en `v5`) | Reprise transparente aux offsets exacts (`epochId` continu de `0 → 7`) |
| **Contrôle d'unicité `(partition, offset)`** | **`0` doublon** | Sémantique **Exactly-Once** mathématiquement vérifiée |

---

### Jalon 3 — Traitement de Graphes (Partie 6)

- **Graphe biparti Livreurs ↔ Restaurants (`06_part6_graphs.ipynb` & `scala/graphx_analysis.scala`) :** construit sur les commandes `DELIVERED` de Silver Parquet → **`350` sommets** (200 restaurants + 150 livreurs) et **`4 962` arêtes** pondérées par volume de livraisons et chiffre d'affaires.
- **Degrés :**
  - **Top 5 Restaurants Hubs (`inDegree = 25` livreurs distincts) :** `R-032`, `R-175`, `R-164`, `R-170`, `R-104`.
  - **Top 5 Livreurs (`outDegree = 34` restaurants distincts desservis) :** `L-RAB-02`, `L-CAS-23`, `L-RAB-05`, `L-RAB-13`, `L-RAB-24`.
- **Composantes Connexes :** **6 composantes exactement** identifiées automatiquement, correspondant aux 6 réseaux urbains isolés (Agadir : 58, Casablanca : 59, Fes : 58, Marrakech : 58, Rabat : 59, Tanger : 58).
- **PageRank & Validation croisée PySpark / Scala :** score identique à **`1.2109`** pour les restaurants les plus centraux (`R-054`, `R-012`, `R-060`, `R-150`, `R-120`, etc.) entre **GraphFrames (PySpark)** et **GraphX (Scala)**.
- **Livrables Gold & Visuel :** export des 350 sommets enrichis vers `s3a://lake/gold/graph_analysis/` et visualisation du sous-graphe de Rabat dans `data/graph_rabat_network.png`.

---

## 6. Feuille de Route du Projet (100 % Complétée)

- [x] **Jalon 1 — Partie 1 :** Déploiement Docker (6 conteneurs), MinIO, Kafka et vérification cluster (`01_part1_cluster.ipynb`)
- [x] **Jalon 1 — Partie 2 :** Spark Core RDD, CA/panier moyen, Top 5, lignage et DAG (`02_part2_rdd.ipynb`)
- [x] **Jalon 1 — Partie 3 :** Spark SQL, DataFrames, Catalyst `BroadcastHashJoin`, UDF vs. natif et Silver Parquet (`03_part3_sql_df.ipynb`)
- [x] **Jalon 2 — Partie 4 :** Kafka & Structured Streaming (fenêtres de 10 min, modes `append`/`complete`/`update`, watermark 10 min, déduplication) (`04_part4_streaming.ipynb`)
- [x] **Jalon 2 — Partie 5 :** Architecture Médaillon complète, table Gold **Delta Lake** (`DESCRIBE HISTORY`, Time Travel) et preuve de reprise **Exactly-Once** après panne (`05_part5_lakehouse_delta.ipynb`)
- [x] **Jalon 3 — Partie 6 :** Analyse de graphes avec **GraphFrames (PySpark)** et **GraphX (Scala)** (degrés, composantes connexes, PageRank, export Gold & visualisation) (`06_part6_graphs.ipynb`, `scala/graphx_analysis.scala`)