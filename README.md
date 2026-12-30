# Plateforme Big Data pour un SaaS multi-tenant (Spark, Kafka, MinIO, Delta Lake, GraphX)

Projet du module **Écosystème Big Data** (classe 5IASDR5, EMSI, année universitaire 2026/2027).

- **Réalisé par :** Adam Sahtellil et Ilyas Kabbouri (binôme)
- **Encadré par :** Pr. Meryem Ennakri
- **Rapport final (Parties 1 à 6, 9 pages) :** [`rapport/Rapport_Final_Ecosysteme_BigData.pdf`](rapport/Rapport_Final_Ecosysteme_BigData.pdf)
- **Rapport final détaillé (50 pages, toutes les captures) :** [`rapport/Rapport_Final_Detaille_Ecosysteme_BigData.pdf`](rapport/Rapport_Final_Detaille_Ecosysteme_BigData.pdf)
- **Rapport du Jalon 1 :** [`rapport/Rapport_Jalon1_Ecosysteme_BigData.pdf`](rapport/Rapport_Jalon1_Ecosysteme_BigData.pdf)

| Jalon | Partie | Contenu | Code |
|---|---|---|---|
| 1 | 1. Cluster et positionnement | Docker Compose (Kafka, Spark Master + 2 Workers, MinIO, Jupyter), bucket `lake`, topic `events`, SparkSession | `notebooks/partie1_cluster.ipynb` |
| 1 | 2. SparkCore (RDD) | `textFile`, `map`, `filter`, `reduceByKey`, top 5, lineage, DAG | `notebooks/partie2_rdd.ipynb` |
| 1 | 3. Spark SQL et DataFrames | schéma `StructType`, API DataFrame + SQL, jointure, UDF vs `when`, Parquet partitionné, `explain(True)` | `notebooks/partie3_dataframes.ipynb` |
| 2 | 4. Structured Streaming | source Kafka, `from_json`, sink console (append / complete), Bronze JSON, watermark 10 min | `jobs/partie4_streaming.py` |
| 2 | 5. Pipeline de production | `dropDuplicatesWithinWatermark`, jointure stream-static, Silver Parquet, fenêtres tumbling / sliding / session, Gold **Delta Lake** (MERGE idempotent), reprise par checkpoint | `jobs/partie5_pipeline.py` |
| 2 | 6. Graphes | GraphFrames (motifs, degrés, isolation des tenants, anomalies) en PySpark ; GraphX (degrés, `connectedComponents`, `pageRank`) en **Scala** | `jobs/partie6_graphframes.py`, `jobs/partie6_graphx.scala` |

### Contenu du dépôt

```
.
├── docker-compose.yml        Kafka, Spark Master + 2 Workers, MinIO (+ console), Jupyter
├── notebooks/                Jalon 1 : partie1_cluster, partie2_rdd, partie3_dataframes (.ipynb)
├── jobs/                     Jalon 2 : scripts lancés avec spark-submit / spark-shell
│   ├── lancer.sh             lanceur PySpark (packages Kafka, S3A, Delta ; logs réduits)
│   ├── lancer_scala.sh       lanceur spark-shell pour GraphX
│   ├── partie4_streaming.py  partie5_pipeline.py  partie6_graphframes.py  partie6_graphx.scala
│   └── sorties/              visualisation du sous-graphe (PNG) et métriques JSON pour le dashboard
├── dashboard/                interface Django de visualisation (python dashboard/manage.py runserver)
├── data/                     producer.py, tenants.json, graph/ (données fournies)
├── rapport/                  rapports PDF : Jalon 1, final (9 pages), final détaillé (50 pages)
└── captures/                 52 captures (Jalon 1 : 1 à 26, Partie 4 : 27 à 31, Partie 5 : 32 à 41, Partie 6 : 42 à 52)
```

---

## 1. Architecture

```
Jalon 1 (batch)
producer.py --mode file ──► events_history.jsonl ──► MinIO lake/bronze/history/
                                                          │
Jalon 2 (temps réel)                                      │
producer.py --mode kafka ──► Kafka (topic events, 3 partitions)
                                    │                     │
                                    ▼                     ▼
              Jupyter = Driver (notebooks, spark-submit, spark-shell)
                                    │  spark://spark-master:7077
                                    ▼
              Spark Master ──► Worker 1 (2 cœurs, 2 Go) / Worker 2 (2 cœurs, 2 Go)
                                    │
                                    ▼
              MinIO lake/  bronze ──► silver (Parquet) ──► gold (Delta Lake + graph_analysis)
                           checkpoints/ (offsets et état du streaming)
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
| Connecteur S3A | `org.apache.hadoop:hadoop-aws:3.3.4` (+ `aws-java-sdk-bundle 1.12.262`) | téléchargé par `--packages` / `spark.jars.packages` |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` (`kafka-clients 3.4.1`) | `--packages` (jobs/lancer.sh) |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` (compatible Spark 3.5) | `--packages` (jobs/lancer.sh) |
| GraphFrames | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (dépôt https://repos.spark-packages.org) | `--packages` via `EXTRA_PACKAGES` |
| GraphX | 3.5.0, inclus dans Spark ; script Scala exécuté par `spark-shell -i` | — |
| Producteur Kafka (hôte) | `kafka-python` (`pip install kafka-python`) | — |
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

### 4.5 Jalon 2 : streaming et graphes (Parties 4, 5, 6)

Les scripts du dossier `jobs/` sont lancés **depuis Windows**, dans le conteneur `jupyter` (le Driver).
Le sink console s'affiche ainsi directement dans le terminal. **Une seule application Spark à la fois**
(la VM Docker dispose d'environ 3,6 Go) ; arrêter chaque script avec **Ctrl+C**.

**Terminal 1 : le producteur** (20 événements/s dans le topic `events`, à laisser tourner)

```powershell
pip install kafka-python
python data/producer.py --mode kafka --rate 20
```

**Terminal 2 : Partie 4 (Structured Streaming)**

```powershell
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py brut        # console append + Bronze JSON
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py comptage    # par tenant et statut (complete)
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py watermark   # fenêtres 5 min + watermark 10 min
```

**Terminal 2 : Partie 5 (pipeline de production)**

```powershell
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py pipeline            # Silver Parquet + Gold Delta
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres tumbling   # 10 min
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres sliding    # 10 min, pas de 5 min
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres session    # inactivité 5 min (~7 min d'attente)
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py gold                # relecture Delta + DESCRIBE HISTORY
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py offsets             # contenu du checkpoint
docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py verif               # preuve sans perte ni doublon
```

Comparaison avec les *consumer groups* Kafka : Structured Streaming **ne valide pas ses offsets dans Kafka**
(ils sont dans le checkpoint), donc `--list` n'affiche aucun groupe Spark. Un consommateur classique, lui,
enregistre ses offsets dans Kafka :

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events --group groupe-demo --from-beginning --max-messages 500
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group groupe-demo
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic events
```

Reprise après arrêt : lancer `pipeline`, l'arrêter (Ctrl+C), laisser le producteur tourner 2 minutes,
relancer `pipeline` : le premier micro-batch repart exactement de l'offset enregistré dans
`lake/checkpoints/partie5_silver/offsets/`, puis `verif` montre 0 doublon et 0 perte hors watermark.

**Partie 6 (graphes)** : le producteur n'est pas nécessaire.

```powershell
docker exec -it -e EXTRA_PACKAGES=graphframes:graphframes:0.8.3-spark3.5-s_2.12 jupyter bash /home/jovyan/jobs/lancer.sh partie6_graphframes.py
docker exec -it jupyter bash /home/jovyan/jobs/lancer_scala.sh partie6_graphx.scala
```

GraphFrames écrit d'abord le graphe en Parquet (`lake/silver/graph/`) : le script GraphX le relit,
il doit donc être lancé **après**.

### 4.6 Interface de visualisation (Django)

Interface locale qui présente les résultats déjà calculés : elle s'ouvre **sans Docker ni Spark**.

```powershell
pip install -r dashboard/requirements.txt
python dashboard/manage.py runserver
```

Ouvrir http://localhost:8000. Deux pages : le tableau de bord (statistiques et graphes)
et le cluster (état des services et liens pour les ouvrir).
L'énoncé cite un tableau de bord Next.js ; celui-ci est fait avec Django.

| Partie | Source des données |
|---|---|
| Entreprises | `data/events_history.jsonl`, résumé par `python dashboard/preparer_donnees.py` |
| Temps réel, activité | table Delta `lake/gold/kpi_tenant_10min` lue dans MinIO avec `deltalake` (sans Spark), relue toutes les 15 s |
| Temps réel, preuve | `jobs/sorties/preuve_streaming.json`, écrit par `partie5_pipeline.py verif` |
| Graphe d'une entreprise, droits d'un utilisateur | `data/graph/` |
| Alertes | `jobs/sorties/graph_metrics_dashboard.json`, écrit par `partie6_graphframes.py` |
| Page Cluster | test des services à l'ouverture de la page |

La partie Temps réel n'indique « En direct » que si la table Gold a été écrite depuis moins de 3 minutes
(étape `pipeline` en marche). Si MinIO est arrêté, elle montre la dernière copie lue, avec sa date.
La version de `preuve_streaming.json` fournie est recopiée de la capture 40 ; relancer `verif` la remplace.

### 4.7 Arrêter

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

Organisation du bucket `lake` (Jalons 1 et 2) :

```
lake/
├── bronze/
│   ├── history/events_history.jsonl          (Jalon 1 : historique brut, 15 Mo)
│   ├── referentiel/tenants.json
│   └── events_raw/date=AAAA-MM-JJ/           (Partie 4 : JSON bruts lus dans Kafka)
├── silver/
│   ├── events_history/tenant_id=../          (Jalon 1 : Parquet dédoublonné)
│   ├── events_clean/tenant_id=../date=../    (Partie 5 : flux dédoublonné + tenant + latency_band)
│   └── graph/{vertices,edges}/               (Partie 6 : graphe préparé, relu par GraphX)
├── gold/
│   ├── kpi_tenant_10min/                     (Partie 5 : table Delta Lake, _delta_log/)
│   └── graph_analysis/<table>/tenant_id=../  (Partie 6 : métriques, degrés, motifs, anomalies,
│                                              PageRank, composantes, comparaison des degrés)
└── checkpoints/
    ├── partie4_bronze/                        (offsets/, commits/, sources/, metadata)
    ├── partie5_silver/                        (+ state/ : état du dédoublonnage)
    └── partie5_gold/                          (+ state/ : état des agrégations fenêtrées)
```

Correspondance supplémentaire pour le Jalon 2 :

| Énoncé | Ce projet |
|---|---|
| `dropDuplicates(["order_id","status"])` + watermark | `dropDuplicatesWithinWatermark(["event_id"])` (Spark 3.5) |
| jointure stream-static avec `restaurants` | jointure avec `tenants.json` (diffusée) |
| Silver partitionné par `city` et `date` | partitionné par `tenant_id` et `date` |
| tumbling 10 min : commandes et CA | nombre d'événements, erreurs, refus, latence moyenne, utilisateurs |
| sliding 10/5 min : taux d'annulation | taux d'erreur (ERROR / total) |
| session par `courier_id` | session par `user_id` (inactivité 5 min) |
| `gold/kpi_city_10min/` | `gold/kpi_tenant_10min/` (Delta, MERGE par micro-batch) |

---

## 6. Principaux résultats

**Jalon 1 (batch)**

| Mesure | Valeur |
|---|---|
| Événements chargés / statut OK | 50 000 / 47 843 |
| Événements OK, 1er tenant | T-01 : 10 790 |
| Top 1 des ressources | RS-01-0195 : 285 accès |
| Lignes Silver après `dropDuplicates(["event_id"])` | 49 031 |
| UDF Python vs `when/otherwise` | 20,71 s vs 8,35 s (**×2,5**) |
| Stratégie de jointure (`explain(True)`) | **BroadcastHashJoin** (`tenants` est diffusée) |

**Jalon 2 (streaming et graphes)** : tests du 01/12/2026, producteur à 20 événements/s

| Mesure | Valeur |
|---|---|
| Micro-batch console (trigger 10 s) | ~180 à 200 événements par batch |
| Watermark 10 min | événements de plus de 10 min de retard rejetés (`numRowsDroppedByWatermark`) |
| Preuve « sans doublon » | Silver : 11 735 lignes = 11 735 `event_id` distincts ; Kafka sur la même plage : 215 doublons envoyés |
| Preuve « sans perte » | 141 `event_id` absents de Silver, **tous** avec plus de 10,5 min de retard (rejet par le watermark) |
| Reprise après arrêt | le 1er batch après redémarrage repart de l'offset du dernier batch validé (`checkpoints/partie5_silver/offsets/`) |
| Table Delta Gold | `DESCRIBE HISTORY` : WRITE puis MERGE, une version par micro-batch (~35 s par MERGE) |
| Graphe | 2 807 sommets (1 441 users, 102 rôles, 1 264 ressources), 15 764 arêtes valides, 51 orphelines |
| Isolation des tenants | 0 collision d'identifiants ; **36 arêtes inter-tenant** (1 HAS_ROLE, 2 CAN_ACCESS, 33 ACCESSED) |
| Motif user → rôle → ressource | 67 866 chaînes (GraphFrames `find`, 2,2 s) |
| Anomalies (7 règles à seuils) | cumul de 10 rôles (U-07-0117), admin désactivé encore actif (U-04-0129, 39 accès), consultant avec un rôle dans T-08 (U-01-0072), rôle T-11 donnant accès à T-02, exports massifs d'un compte de service |
| GraphX vs GraphFrames | 0 écart de degré sur 2 807 sommets ; 1 composante connexe par tenant ; PageRank max = rôle MEMBER |

---|---|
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
| Docker ne répond plus (`500 Internal Server Error`), PC figé | RAM saturée : plusieurs applications Spark tournent en même temps, ou disque C: plein | arrêter chaque script avec **Ctrl+C** ; vérifier sur http://localhost:8080 qu'aucune application ne reste « RUNNING » ; garder plusieurs Go libres sur C: |
| `Lost executor ... heartbeat` pendant la Partie 6 | mémoire insuffisante pour 2 Executors | `docker compose stop kafka minio-console`, puis lancer avec `-e CORES_MAX=2` (un seul Executor) |
| Rien ne s'affiche pendant ~40 s au lancement d'un script | démarrage de la JVM et de l'application Spark | normal ; le 1er micro-batch apparaît ensuite toutes les 10 à 20 s |
| `Failed to find data source: kafka` | packages non chargés | toujours passer par `jobs/lancer.sh` (il ajoute `--packages`) |
| `Update output mode not supported for session window` | limite de Spark | les sessions utilisent le mode **append** |
