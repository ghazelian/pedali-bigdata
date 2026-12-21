# Pedali.ma — Plateforme Big Data de Mobilité Partagée

> **Contexte académique :** Ce dépôt a été réalisé dans le cadre d'un projet de 5ème année d'ingénierie informatique (module **Écosystème Big Data 2**, EMSI Rabat). **Pedali.ma** est une entreprise fictive de vélos et trottinettes en libre-service opérant à Casablanca, Rabat, Marrakech et Tanger, utilisée comme cas d'étude pour concevoir et déployer une plateforme Big Data.

L'objectif de ce projet est d'implémenter une chaîne analytique distribuée pour le suivi des trajets (batch et temps réel) et l'analyse du réseau de stations avec **Apache Spark**, **Apache Kafka**, **Delta Lake**, **MinIO**, **GraphX** et **GraphFrames**.

---

## Architecture & Versions Techniques

L'ensemble de l'infrastructure est orchestré via `docker-compose.yml` sur le réseau bridge `pedali-net` :

| Service (`container_name`) | Image / Version | Rôle | Ports exposés |
| :--- | :--- | :--- | :--- |
| **`kafka`** | `docker.io/apache/kafka:3.9.0` (mode KRaft) | Bus de messages temps réel sans Zookeeper (topic `trips`, 3 partitions) | `9092` (hôte), `29092` (interne) |
| **`spark-master`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | Cluster Manager Standalone (`spark://spark-master:7077`) | `7077` (RPC), `8080` (Master UI) |
| **`spark-worker-1` & `2`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | 2 Executors de 2 cœurs et 2 Go RAM chacun (**4 cœurs au total**) | `8081`, `8082` (Worker UI) |
| **`minio`** | `docker.io/bitnamilegacy/minio:2025.4.22` | Stockage objet compatible S3 (Data Lake `lake` créé au démarrage) | `9000` (API S3), `9001` (Console) |
| **`jupyter`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | Driver Spark exécutant les notebooks PySpark & `spark-shell` (token : `pedali`, Scala `2.12.18`) | `8888` (JupyterLab), `4040` (Spark UI) |

### Dépendances & Connecteurs

- **Connecteurs S3A (Spark ↔ MinIO) :** `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262`
- **Structured Streaming Kafka (Jalon 2) :** `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`
- **Delta Lake (Jalon 2) :** `io.delta:delta-spark_2.12:3.1.0`
- **GraphFrames & GraphX (Jalon 2) :** `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (JAR Maven) + paquet Python `graphframes` dans le conteneur `jupyter`
- **Générateur de données (`producer.py`) :** Python ≥ 3.10 avec `kafka-python` (pour l'injection vers Kafka en Parties 4 et 5)

---

## Structure du Dépôt

```text
pedali-bigdata/
├── docker-compose.yml          # Orchestration du cluster (Kafka, Spark, MinIO, Jupyter)
├── graphx_analysis.scala       # Partie 6 : Analyse de graphe distribuée avec GraphX (Scala)
├── producer.py                # Générateur d'événements trajets (mode fichier et mode Kafka)
├── stations_generator.py      # Générateur du référentiel statique des 400 stations
├── stations.json              # Référentiel des stations (Casablanca, Rabat, Marrakech, Tanger)
└── notebooks/
    ├── marrakech_network.png   # Visualisation du réseau principal de Marrakech (Partie 6)
    ├── partie_1.ipynb          # Partie 1 : Vérification de la SparkSession et du cluster
    ├── partie_2.ipynb          # Partie 2 : Traitement batch bas niveau avec SparkCore (RDD)
    ├── partie_3.ipynb          # Partie 3 : Analyse structurée avec Spark SQL, DataFrames & Parquet
    ├── partie_4.ipynb          # Partie 4 : Structured Streaming depuis Kafka & Watermarking
    ├── partie_5.ipynb          # Partie 5 : Pipeline production (dédoublonnage, fenêtres, Delta Lake)
    └── partie_6.ipynb          # Partie 6 : Analyse de graphes avec GraphFrames (PySpark)
```

---

## Guide de Démarrage (Jalon 1 : Parties 1 à 3)

### 1. Démarrer l'infrastructure Docker / Podman

```bash
docker compose up -d
```

Ou avec Podman :

```bash
podman compose up -d
```

### 2. Initialiser le Data Lake (MinIO) et le topic Kafka

1. **MinIO (`http://localhost:9001`)** : Se connecter avec `admin` / `password123` (le bucket `lake` est créé automatiquement au démarrage), puis créer les dossiers `bronze/history/` et `bronze/ref/`.
2. **Topic Kafka (`trips`, 3 partitions)** :

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --create --topic trips \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1
```

(Remplacer `docker` par `podman` sous Podman.)

### 3. Générer et charger les données sources (Couche Bronze)

1. Générer l'historique de 50 000 trajets :

```bash
python3 producer.py --mode file --n 50000
```

2. Déposer les fichiers dans le bucket `lake` sur MinIO (`http://localhost:9001`) :

   - `trips_history.jsonl` → `lake/bronze/history/trips_history.jsonl`
   - `stations.json` → `lake/bronze/ref/stations.json`

### 4. Exécuter les notebooks Batch (Parties 1 à 3)

Ouvrir JupyterLab sur `http://localhost:8888/?token=pedali` et exécuter séquentiellement les notebooks (en arrêtant le kernel entre chaque notebook via **Kernel → Shut Down Kernel** pour libérer les 4 cœurs) :

- **`notebooks/partie_1.ipynb`** : Connexion au Master (`spark://spark-master:7077`) et contrôle des ressources.
- **`notebooks/partie_2.ipynb`** : Agrégations RDD (`reduceByKey`, `takeOrdered`), analyse du lineage (`toDebugString()`) et du DAG (`http://localhost:4040`).
- **`notebooks/partie_3.ipynb`** : Schémas explicites (`StructType`), requêtes Spark SQL, jointure `BroadcastHashJoin`, comparaison UDF vs `when/otherwise` et export Parquet partitionné par ville dans `lake/silver/trips_history/`.

---

## Guide de Démarrage (Jalon 2 : Parties 4 à 6)

### 1. Préparer les dépendances Python dans le conteneur Jupyter

L'image officielle `jupyter/pyspark-notebook:spark-3.5.0` n'inclut pas par défaut le client Python `kafka-python` ni le wrapper Python `graphframes`.

Les installer une fois dans le conteneur `jupyter` :

```bash
docker exec -it jupyter pip install -q kafka-python graphframes
```

(Remplacer `docker` par `podman` sous Podman.)

### 2. Lancer le producteur temps réel Kafka (Parties 4 & 5)

Pour exécuter `producer.py` depuis le conteneur `jupyter` sans polluer la machine hôte :

- Se placer dans `/home/jovyan/work` avec `-w /home/jovyan/work` afin que `producer.py` trouve `stations.json` via son chemin relatif.
- Spécifier `--bootstrap-servers kafka:29092` (adresse interne sur le réseau `pedali-net`, le port `localhost:9092` étant réservé à l'hôte).

```bash
docker exec -it -w /home/jovyan/work jupyter python producer.py \
  --mode kafka --rate 20 --bootstrap-servers kafka:29092
```

Laisser ce terminal actif pendant l'exécution des Parties 4 et 5, puis l'arrêter avec `Ctrl+C`.

### 3. Exécuter les notebooks Streaming & GraphFrames (Parties 4 à 6)

Ouvrir `http://localhost:8888/?token=pedali` et exécuter les notebooks dans l'ordre (en arrêtant le kernel entre chaque notebook pour libérer les 4 cœurs) :

- **`notebooks/partie_4.ipynb`** : Lecture du topic `trips`, désérialisation JSON, affichage console (`append`), archivage brut dans `lake/bronze/trips_raw/` et agrégation par ville/statut avec watermark de 10 minutes.
- **`notebooks/partie_5.ipynb`** : Dédoublonnage (`dropDuplicates(["trip_id", "status"])`), enrichissement stream-static avec `stations.json`, écriture Silver Parquet (`lake/silver/trips_clean/`), fenêtres tumbling / sliding / session, écriture Gold Delta Lake (`lake/gold/kpi_city_10min/`), audit `DESCRIBE HISTORY` et test de reprise sur checkpoint.
- **`notebooks/partie_6.ipynb`** : Construction du graphe orienté stations–trajets avec GraphFrames, détection de motifs (`find()`), calcul des soldes nets par période, recommandations de rééquilibrage, visualisation du réseau et export Parquet dans `lake/gold/graph_analysis/`.

### 4. Exécuter l'analyse GraphX en Scala (Partie 6)

Une fois les tables `vertices_num` et `edges_num` exportées dans `lake/gold/graph_analysis/` par `partie_6.ipynb` (et le kernel Jupyter arrêté pour libérer les 4 cœurs), lancer le script Scala via `spark-shell` :

```bash
docker exec -it -w /home/jovyan/work jupyter spark-shell \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=admin \
  --conf spark.hadoop.fs.s3a.secret.key=password123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i graphx_analysis.scala
```

### 5. Commandes de vérification Data Lake & Kafka

- **Vérifier l'arborescence complète MinIO (Bronze, Silver, Gold, Checkpoints) :**

```bash
docker exec -it minio mc alias set local http://localhost:9000 admin password123
docker exec -it minio mc ls --recursive local/lake/
```

- **Comparer la gestion des offsets Kafka vs Checkpoints Spark :**

```bash
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --all-groups
```

---

## Publication du projet

Une fois le fichier `README.md` enregistré et vérifié :

```bash
git add README.md
git commit -m "docs: update README with Jalon 2 instructions"
git push origin main
```
