# Pedali.ma — Plateforme Big Data de Mobilité Partagée

> **Contexte académique :** Ce dépôt a été réalisé dans le cadre d'un projet de 5ème année d'ingénierie informatique (module **Écosystème Big Data 2**, EMSI Rabat). **Pedali.ma** est une entreprise fictive de vélos et trottinettes en libre-service opérant à Casablanca, Rabat, Marrakech et Tanger, utilisée comme cas d'étude pour concevoir et déployer une plateforme Big Data.

L'objectif de ce projet est d'implémenter une chaîne analytique distribuée pour le suivi des trajets (batch et temps réel) et l'analyse du réseau de stations avec **Apache Spark**, **Apache Kafka**, **MinIO**, **GraphX** et **GraphFrames**.


## Architecture & Versions Techniques
L'ensemble de l'infrastructure est orchestré via `docker-compose.yml` sur le réseau bridge `pedali-net` :

| Service (`container_name`) | Image / Version | Rôle | Ports exposés |
| :--- | :--- | :--- | :--- |
| **`kafka`** | `docker.io/apache/kafka:3.9.0` (mode KRaft) | Bus de messages temps réel sans Zookeeper (topic `trips`, 3 partitions) | `9092` (hôte), `29092` (interne) |
| **`spark-master`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | Cluster Manager Standalone (`spark://spark-master:7077`) | `7077` (RPC), `8080` (Master UI) |
| **`spark-worker-1` & `2`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | 2 Executors de 2 cœurs et 2 Go RAM chacun (**4 cœurs au total**) | `8081`, `8082` (Worker UI) |
| **`minio`** | `docker.io/bitnamilegacy/minio:2025.4.22` | Stockage objet compatible S3 (Data Lake `lake` créé au démarrage) | `9000` (API S3), `9001` (Console) |
| **`jupyter`** | `docker.io/jupyter/pyspark-notebook:spark-3.5.0` | Driver Spark exécutant les notebooks PySpark (token : `pedali`) | `8888` (JupyterLab), `4040` (Spark UI) |

### Dépendances & Connecteurs
* **Connecteurs S3A (Spark \(\leftrightarrow\) MinIO) :** `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262` (téléchargés automatiquement via `spark.jars.packages` dans chaque notebook).
* **Générateur de données (`producer.py`) :** Python ≥ 3.10 avec `kafka-python` (pour l'injection vers Kafka en Partie 4).



## Structure du Dépôt

```text
pedali-bigdata/
├── docker-compose.yml        # Orchestration du cluster (Kafka, Spark, MinIO, Jupyter)
├── producer.py               # Générateur d'événements trajets (mode fichier et mode Kafka)
├── stations_generator.py     # Générateur du référentiel statique des 400 stations
├── stations.json             # Référentiel des stations (Casablanca, Rabat, Marrakech, Tanger)
└── notebooks/
    ├── partie_1.ipynb        # Partie 1 : Vérification de la SparkSession et du cluster
    ├── partie_2.ipynb        # Partie 2 : Traitement batch bas niveau avec SparkCore (RDD)
    └── partie_3.ipynb        # Partie 3 : Analyse structurée avec Spark SQL, DataFrames & Parquet
```

---

## Guide de Démarrage (Jalon 1 : Parties 1 à 3)

### 1. Démarrer l'infrastructure Docker / Podman
```bash
docker compose up -d
```
*(Ou `podman-compose up -d` sous Podman.)*

### 2. Initialiser le Data Lake (MinIO) et le topic Kafka
1. **MinIO (`http://localhost:9001`) :** Se connecter avec `admin` / `password123` (le bucket **`lake`** est créé automatiquement au démarrage), puis créer les dossiers `bronze/history/` et `bronze/ref/`.
2. **Topic Kafka (`trips`, 3 partitions) :**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
     --create --topic trips \
     --bootstrap-server localhost:9092 \
     --partitions 3 --replication-factor 1
   ```
   *(Remplacer `docker` par `podman` sous Podman.)*

### 3. Générer et charger les données sources (Couche Bronze)
1. Générer l'historique de `50 000` trajets :
   ```bash
   python3 producer.py --mode file --n 50000
   ```
2. Déposer dans le bucket `lake` sur MinIO (`http://localhost:9001`) :
   * `trips_history.jsonl` $\rightarrow$ `lake/bronze/history/trips_history.jsonl`
   * `stations.json` $\rightarrow$ `lake/bronze/ref/stations.json`

### 4. Exécuter les notebooks PySpark
Ouvrir JupyterLab sur **`http://localhost:8888/?token=pedali`** et exécuter séquentiellement (en arrêtant le kernel entre chaque notebook pour libérer les 4 cœurs) :
* `notebooks/partie_1.ipynb` : Connexion au Master (`spark://spark-master:7077`) et contrôle des ressources.
* `notebooks/partie_2.ipynb` : Agrégations RDD (`reduceByKey`, `takeOrdered`), analyse du lineage (`toDebugString()`) et du DAG (`http://localhost:4040`).
* `notebooks/partie_3.ipynb` : Schémas explicites (`StructType`), requêtes Spark SQL, jointure `BroadcastHashJoin`, comparaison UDF vs `when/otherwise` et export Parquet partitionné par ville dans `lake/silver/trips_history/`.
