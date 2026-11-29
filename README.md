# Plateforme Big Data pour un SaaS multi-tenant : Jalon 1 (batch)

Projet du module **Écosystème Big Data** (5IASDR, EMSI, année universitaire 2026/2027).

- **Réalisé par :** Adam Sahtellil et Ilyas Kabbouri (binôme)
- **Encadré par :** Pr. Meryem Ennakri
- **Rapport du Jalon 1 :** [`rapport/Rapport_Jalon1_Ecosysteme_BigData.pdf`](rapport/Rapport_Jalon1_Ecosysteme_BigData.pdf)

Le Jalon 1 couvre les **Parties 1, 2 et 3** :

| Partie | Contenu | Notebook |
|---|---|---|
| 1. Cluster et positionnement | Docker Compose (Kafka, Spark Master + 2 Workers, MinIO, Jupyter), bucket `lake`, topic `events`, SparkSession | `notebooks/partie1_cluster.ipynb` |
| 2. SparkCore (RDD) | `textFile`, `map`, `filter`, `reduceByKey`, top 5, lineage, DAG | `notebooks/partie2_rdd.ipynb` |
| 3. Spark SQL et DataFrames | schéma `StructType`, API DataFrame + SQL, jointure, UDF vs `when`, Parquet partitionné, `explain(True)` | `notebooks/partie3_dataframes.ipynb` |

### Contenu du dépôt

```
.
├── docker-compose.yml        Kafka, Spark Master + 2 Workers, MinIO (+ console), Jupyter
├── notebooks/                partie1_cluster, partie2_rdd, partie3_dataframes (.ipynb)
├── data/                     producer.py, tenants.json, graph/ (données fournies)
├── rapport/                  rapport PDF du Jalon 1
└── captures/                 captures d'écran demandées (Spark UI, MinIO, Kafka, explain…)
```

---

## 1. Architecture

```
producer.py ──► events_history.jsonl ──► MinIO  lake/bronze/history/
                                              │
          Jupyter (Driver PySpark) ◄──────────┘
                 │  spark://spark-master:7077
                 ▼
          Spark Master ──► Worker 1 (2 cœurs, 2 Go)
                       └─► Worker 2 (2 cœurs, 2 Go)
                 │
                 ▼
          MinIO  lake/silver/events_history/  (Parquet partitionné par tenant_id)
```

| Service | Rôle | Port(s) sur la machine |
|---|---|---|
| `kafka` | bus de messages, mode KRaft (topic `events`, 3 partitions). Utilisé au Jalon 2 | 9092 |
| `spark-master` | Cluster Manager (mode standalone) | 8080 (UI), 7077 |
| `spark-worker-1`, `spark-worker-2` | hébergent les Executors | 8081, 8082 |
| `minio` | stockage objet S3 (bucket `lake` créé automatiquement) | 9000 (API S3), 9001 |
| `minio-console` | interface web de MinIO | **9090** |
| `jupyter` | notebooks PySpark : c'est le **Driver** | **8888** (Jupyter), **4040** (Spark UI de l'application) |

---

## 2. Versions utilisées

| Composant | Version | Image Docker |
|---|---|---|
| Apache Spark | **3.5.0** (Scala 2.12.18, Hadoop 3.3.4) | `quay.io/jupyter/pyspark-notebook:spark-3.5.0` |
| Python (driver et executors) | **3.11.8** | même image |
| Java | OpenJDK **17.0.9** | même image |
| Connecteur S3A | `org.apache.hadoop:hadoop-aws:3.3.4` (+ `aws-java-sdk-bundle 1.12.262`) | téléchargé par `spark.jars.packages` |
| Apache Kafka | **3.8.0** (KRaft, sans ZooKeeper) | `apache/kafka:3.8.0` |
| MinIO server / client `mc` | 2025-07-23 / 2025-07-21 | `bitnamilegacy/minio:2025.7.23-debian-12-r5` |
| Console MinIO | 2.0.2 | `bitnamilegacy/minio-object-browser:2.0.2-debian-12-r4` |
| Docker / Docker Compose | 29.9.3 / 5.7.0 | — |

> **Pourquoi la même image pour le Master, les Workers et Jupyter ?** Le driver et les executors doivent
> avoir exactement la même version de Spark **et de Python**. Sinon, Spark échoue avec l'erreur
> `Python in worker has different version than that in driver`.
>
> **Pourquoi des images `bitnamilegacy` pour MinIO ?** Les images officielles `minio/minio` et `minio/mc`
> ne sont plus publiées (Docker Hub et quay.io), et les binaires ne sont plus téléchargeables (HTTP 410).
> Depuis 2025, la console web n'est plus intégrée au serveur : elle tourne dans un conteneur séparé (`minio-console`).

---

## 3. Prérequis

- **Docker Desktop** démarré (« Engine running »).
- **Python 3.8+** sur la machine hôte, uniquement pour lancer `producer.py`.
- Environ **8 Go d'espace disque** pour les images, dont 6,7 Go pour l'image PySpark.
- Mémoire : la VM Docker doit avoir **au moins 4 Go**. Voir la section 7 (Dépannage).

---

## 4. Lancement pas à pas

Toutes les commandes se lancent depuis le dossier `saas-bigdata/`.

### 4.1 Démarrer l'environnement (Partie 1)

```powershell
docker compose up -d
docker compose ps        # 7 conteneurs "Up"
```

Vérifications :

- http://localhost:8080 : Spark Master UI, avec **2 Workers ALIVE** et 4 cœurs.
- http://localhost:9090 : console MinIO (`minioadmin` / `minioadmin`), avec le bucket **`lake`**.

### 4.2 Créer le topic Kafka `events` (3 partitions)

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic events --partitions 3 --replication-factor 1 --bootstrap-server kafka:29092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic events --bootstrap-server kafka:29092
```

### 4.3 Générer l'historique et le ranger dans la couche Bronze (Partie 2)

```powershell
cd data
python producer.py --mode file --n 50000          # -> events_history.jsonl (50 000 événements, graine 42)
cd ..
docker exec minio mc cp /data-host/events_history.jsonl local/lake/bronze/history/
docker exec minio mc cp /data-host/tenants.json        local/lake/bronze/referentiel/
docker exec minio mc ls --recursive local/lake/
```

> Le dossier `data/` est monté **en lecture seule** dans le conteneur MinIO sous `/data-host`.
> Les Workers Spark ne voient pas `data/` : tout fichier lu par Spark doit donc se trouver dans MinIO (`s3a://lake/...`).

### 4.4 Exécuter les notebooks

1. Ouvrir http://localhost:8888 (token : `bigdata`), puis le dossier `work/`.
2. Exécuter les notebooks **dans l'ordre**, **un seul à la fois** :
   `partie1_cluster.ipynb` → `partie2_rdd.ipynb` → `partie3_dataframes.ipynb`.
3. À la fin de chaque notebook : `spark.stop()`, puis **Kernel → Shut Down Kernel**.

Configuration de la SparkSession commune aux trois notebooks :

```python
spark = (SparkSession.builder
         .appName("...")
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.executor.memory", "1g")
         .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .getOrCreate())
```

Pendant l'exécution, la Spark UI de l'application (jobs, DAG, stages, onglet SQL) est sur http://localhost:4040.

### 4.5 Arrêter

```powershell
docker compose stop      # arrête les conteneurs (les données MinIO sont conservées)
docker compose down      # supprime les conteneurs (le volume minio-data est conservé)
docker compose down -v   # supprime aussi le volume : le contenu du bucket lake est perdu
```

---

## 5. Données

Les données fournies sont celles du **SaaS multi-tenant**. Le tableau ci-dessous fait correspondre l'énoncé (version « commandes ») à ces données :

| Énoncé | Ce projet |
|---|---|
| `orders_history.jsonl` | `events_history.jsonl` (50 000 événements, du 09/11 au 15/11/2026) |
| `restaurants.json` | `tenants.json` (12 entreprises clientes) |
| commandes `DELIVERED` | événements `status = OK` |
| CA / panier moyen par ville | nombre d'événements, taux d'erreur et latence moyenne **par tenant** |
| top 5 restaurants | top 5 **ressources** les plus consultées |
| CA par catégorie et ville | activité par **plan** / **secteur** et par tenant |
| UDF `distance_band` | UDF `latency_band` : rapide (< 200 ms), moyen (200-1000 ms), lent (> 1000 ms) |
| partitionnement par `city` | partitionnement par **`tenant_id`** |

Organisation du bucket `lake` à la fin du Jalon 1 :

```
lake/
├── bronze/
│   ├── history/events_history.jsonl        (brut, 15 Mo)
│   └── referentiel/tenants.json
└── silver/
    └── events_history/                     (Parquet snappy, dédoublonné, + latency_band et date)
        ├── tenant_id=T-01/  …  tenant_id=T-12/
        └── _SUCCESS
```

---

## 6. Principaux résultats

| Mesure | Valeur |
|---|---|
| Événements chargés / statut OK | 50 000 / 47 843 |
| Événements OK, 1er tenant | T-01 : 10 790 |
| Top 1 des ressources | RS-01-0195 : 285 accès |
| Lignes Silver après `dropDuplicates(["event_id"])` | 49 031 |
| UDF Python vs `when/otherwise` | 20,71 s vs 8,35 s (**×2,5**) |
| Stratégie de jointure (`explain(True)`) | **BroadcastHashJoin** (`tenants` est diffusée) |

---

## 7. Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| Jupyter ne répond plus, un Executor est perdu (`exit code 137`, `heartbeat timed out`) | mémoire de la VM Docker saturée, en général parce que plusieurs notebooks Spark sont ouverts | garder **un seul** notebook actif ; fermer les autres avec Kernel → Shut Down Kernel ; si besoin, augmenter la mémoire dans Docker Desktop → Settings → Resources |
| `Only one SparkContext should be running in this JVM` | la cellule SparkSession a été exécutée deux fois | Kernel → Restart Kernel, puis exécuter la cellule **une seule fois** |
| `ERR_EMPTY_RESPONSE` sur le port 9001 | la console n'est plus intégrée à MinIO | utiliser **http://localhost:9090** (service `minio-console`) |
| `defaultParallelism` = 2 au lieu de 4 | le 2ᵉ Worker n'était pas encore enregistré | attendre quelques secondes et relancer la cellule |
| `pull access denied for minio/mc` | images officielles MinIO retirées | utiliser les images `bitnamilegacy/*` du `docker-compose.yml` |
| `lookup quay.io: no such host` pendant `docker compose up` | DNS de Docker Desktop | redémarrer Docker Desktop, puis `docker pull hello-world` pour tester |
| `(unhealthy)` sur les conteneurs Spark | le test de santé de l'image vérifie Jupyter, pas Spark | sans conséquence : vérifier les Workers sur le port 8080 |
