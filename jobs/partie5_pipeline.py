"""
Partie 5 - Pipeline de production Spark-Kafka (Silver Parquet + Gold Delta Lake)

Pre-requis : le producteur tourne dans un autre terminal :
    python data/producer.py --mode kafka --rate 20

Lancement depuis Windows (une etape a la fois, arret avec Ctrl+C) :
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py pipeline
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres tumbling
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres sliding
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py fenetres session
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py gold
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py offsets
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie5_pipeline.py verif

  pipeline  -> questions 1, 2, 3 et 5 : dedoublonnage + watermark, jointure stream-static
               avec tenants, latency_band, Silver Parquet (tenant_id/date) et Gold Delta
               (KPI par fenetre tumbling de 10 min, MERGE idempotent)
  fenetres  -> question 4 : fenetres tumbling / sliding / session affichees en console
  gold      -> question 5 : relecture batch de la table Delta + DESCRIBE HISTORY
  offsets   -> question 6 : contenu des fichiers offsets/ et commits/ du checkpoint
  verif     -> question 6 : preuve « sans perte ni doublon » (Silver compare a Kafka)
"""
import json
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, TimestampType, DateType)

ETAPE = sys.argv[1] if len(sys.argv) > 1 else "pipeline"
OPTION = sys.argv[2] if len(sys.argv) > 2 else ""
LAKE = "s3a://lake"
SILVER = f"{LAKE}/silver/events_clean/"
GOLD = f"{LAKE}/gold/kpi_tenant_10min/"
CHK_SILVER = f"{LAKE}/checkpoints/partie5_silver/"
CHK_GOLD = f"{LAKE}/checkpoints/partie5_gold/"

spark = (SparkSession.builder
         .appName(f"Partie5_{ETAPE}{'_' + OPTION if OPTION else ''}")
         .config("spark.driver.host", "jupyter")
         # Delta Lake (package io.delta:delta-spark_2.12:3.2.0 passe par lancer.sh)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         # MinIO (S3A)
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema_events = StructType([
    StructField("event_id",    StringType(),    True),
    StructField("tenant_id",   StringType(),    True),
    StructField("user_id",     StringType(),    True),
    StructField("session_id",  StringType(),    True),
    StructField("event_type",  StringType(),    True),
    StructField("resource_id", StringType(),    True),
    StructField("endpoint",    StringType(),    True),
    StructField("method",      StringType(),    True),
    StructField("status",      StringType(),    True),
    StructField("http_status", IntegerType(),   True),
    StructField("latency_ms",  IntegerType(),   True),
    StructField("client",      StringType(),    True),
    StructField("event_time",  TimestampType(), True),
])
schema_tenants = StructType([
    StructField("tenant_id",  StringType(),  True),
    StructField("name",       StringType(),  True),
    StructField("sector",     StringType(),  True),
    StructField("plan",       StringType(),  True),
    StructField("city",       StringType(),  True),
    StructField("seats",      IntegerType(), True),
    StructField("created_at", DateType(),    True),
])


def lire_kafka():
    """Source Kafka -> colonnes typees (comme en Partie 4) + partition/offset pour les preuves."""
    brut = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", "events")
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 5000)          # limite la taille d'un micro-batch
            .load())
    return (brut.select("partition", "offset",
                        F.col("timestamp").alias("kafka_time"),
                        F.from_json(F.col("value").cast("string"), schema_events).alias("e"))
                .select("partition", "offset", "kafka_time", "e.*"))


def nettoyer(events, retard_max="10 minutes"):
    """Questions 1 et 2 : dedoublonnage avec watermark + enrichissement stream-static."""
    tenants = spark.read.schema(schema_tenants).json(f"{LAKE}/bronze/referentiel/tenants.json")
    return (events
            .withWatermark("event_time", retard_max)
            # meme event_id = doublon ; l'etat est purge une fois le watermark depasse
            .dropDuplicatesWithinWatermark(["event_id"])
            .join(F.broadcast(tenants.select("tenant_id", "name", "sector", "plan")),
                  "tenant_id", "left")                     # jointure stream-static
            .withColumn("latency_band",
                        F.when(F.col("latency_ms") < 200, "rapide")
                         .when(F.col("latency_ms") <= 1000, "moyen")
                         .otherwise("lent"))
            .withColumn("date", F.to_date("event_time")))


def suivre(queries):
    vus = {}
    try:
        while any(q.isActive for q in queries):
            for q in queries:
                p = q.lastProgress
                if p and vus.get(q.name) != p["batchId"]:
                    vus[q.name] = p["batchId"]
                    ligne = f">>> [{q.name}] batch {p['batchId']} : {p['numInputRows']} lignes lues"
                    wm = p.get("eventTime", {}).get("watermark")
                    if wm:
                        etats = p.get("stateOperators", [])
                        drop = sum(s.get("numRowsDroppedByWatermark", 0) for s in etats)
                        ligne += f" | watermark {wm} | rejetees (retard) : {drop}"
                    fin = p["sources"][0].get("endOffset") if p.get("sources") else None
                    if fin:
                        ligne += f" | offsets fin : {fin}"
                    print(ligne, flush=True)
            for q in queries:
                if q.exception():
                    raise q.exception()
            time.sleep(1)
    except KeyboardInterrupt:
        print(">>> Ctrl+C : arret des requetes", flush=True)
        for q in queries:
            try:
                q.stop()
            except Exception:
                pass


# ============================================================ pipeline (Silver + Gold)
def kpi_tumbling(clean):
    """KPI par tenant et par fenetre tumbling de 10 minutes."""
    return (clean
            .groupBy(F.window("event_time", "10 minutes"), "tenant_id")
            .agg(F.count("*").alias("nb_evenements"),
                 F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0)).alias("nb_erreurs"),
                 F.sum(F.when(F.col("status") == "DENIED", 1).otherwise(0)).alias("nb_refus"),
                 F.round(F.avg("latency_ms"), 1).alias("latence_moy_ms"),
                 F.approx_count_distinct("user_id").alias("nb_utilisateurs"))
            .select(F.col("window.start").alias("fenetre_debut"),
                    F.col("window.end").alias("fenetre_fin"),
                    "tenant_id", "nb_evenements", "nb_erreurs", "nb_refus",
                    F.round(100 * F.col("nb_erreurs") / F.col("nb_evenements"), 2).alias("taux_erreur_pct"),
                    "latence_moy_ms", "nb_utilisateurs"))


def ecrire_gold(batch_df, batch_id):
    """Sink Gold idempotent : MERGE (upsert) dans la table Delta.
    Rejouer le meme micro-batch apres une panne donne le meme resultat (pas de doublon)."""
    from delta.tables import DeltaTable
    # table minuscule (12 tenants x quelques fenetres) : 1 seul fichier, pas de partitionnement
    batch_df = batch_df.withColumn("maj_batch_id", F.lit(batch_id)).coalesce(1)
    if not DeltaTable.isDeltaTable(spark, GOLD):
        batch_df.write.format("delta").save(GOLD)
        return
    (DeltaTable.forPath(spark, GOLD).alias("g")
        .merge(batch_df.alias("b"),
               "g.tenant_id = b.tenant_id AND g.fenetre_debut = b.fenetre_debut")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


if ETAPE == "pipeline":
    clean = nettoyer(lire_kafka())

    silver = (clean.writeStream.queryName("silver_parquet")
              .format("parquet")
              .option("path", SILVER)
              .option("checkpointLocation", CHK_SILVER)
              .partitionBy("tenant_id", "date")
              .outputMode("append")
              .trigger(processingTime="20 seconds")
              .start())

    gold = (kpi_tumbling(clean).writeStream.queryName("gold_delta")
            .foreachBatch(ecrire_gold)
            .option("checkpointLocation", CHK_GOLD)
            .outputMode("update")          # seules les fenetres modifiees -> MERGE
            .trigger(processingTime="1 minute")     # un MERGE par minute suffit pour des KPI
            .start())
    suivre([silver, gold])

# ============================================================ fenetres (console)
elif ETAPE == "fenetres":
    # session : watermark de 2 min pour voir des sessions fermees apres ~7 min (5 min
    # d'inactivite + 2 min) au lieu de ~15 min ; les autres fenetres gardent 10 min.
    clean = nettoyer(lire_kafka(), "2 minutes" if OPTION == "session" else "10 minutes")
    if OPTION == "tumbling":
        # fenetre fixe de 10 min : nombre d'evenements et latence moyenne par tenant
        res = (kpi_tumbling(clean)
               .select("fenetre_debut", "fenetre_fin", "tenant_id", "nb_evenements",
                       "nb_erreurs", "latence_moy_ms"))
        mode = "update"
    elif OPTION == "sliding":
        # fenetre de 10 min qui glisse toutes les 5 min : taux d'erreur (ERROR / total)
        res = (clean
               .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "tenant_id")
               .agg(F.count("*").alias("nb_evenements"),
                    F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0)).alias("nb_erreurs"),
                    F.round(100 * F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0))
                            / F.count("*"), 2).alias("taux_erreur_pct"))
               .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                       "tenant_id", "nb_evenements", "nb_erreurs", "taux_erreur_pct"))
        mode = "update"
    elif OPTION == "session":
        # session de travail d'un utilisateur : se ferme apres 5 min d'inactivite
        res = (clean
               .groupBy(F.session_window("event_time", "5 minutes"), "tenant_id", "user_id")
               .agg(F.count("*").alias("nb_actions"),
                    F.min("event_time").alias("premiere_action"),
                    F.max("event_time").alias("derniere_action"))
               .select("tenant_id", "user_id", "premiere_action", "derniere_action",
                       # duree reelle de travail (la fin de session_window ajoute les 5 min d'inactivite)
                       F.round((F.col("derniere_action").cast("long")
                                - F.col("premiere_action").cast("long")) / 60, 1)
                        .alias("duree_session_min"),
                       "nb_actions",
                       F.col("session_window.end").alias("fermeture_session")))
        mode = "append"      # update interdit pour session_window : une session est emise une fois fermee
    else:
        sys.exit("Choisir : fenetres tumbling | sliding | session")
    q = (res.writeStream.queryName(f"fenetre_{OPTION}")
         .format("console").outputMode(mode)
         .option("truncate", "false").option("numRows", 25)
         .trigger(processingTime="20 seconds")
         .start())
    suivre([q])

# ============================================================ gold (lecture batch + historique)
elif ETAPE == "gold":
    gold = spark.read.format("delta").load(GOLD)
    print(f"\n=== Table Delta Gold : {gold.count()} lignes (tenant x fenetre de 10 min) ===")
    (gold.orderBy(F.desc("fenetre_debut"), "tenant_id")
         .drop("maj_batch_id").show(15, truncate=False))
    print("=== Total par tenant (toutes fenetres) ===")
    (gold.groupBy("tenant_id")
         .agg(F.sum("nb_evenements").alias("nb_evenements"),
              F.sum("nb_erreurs").alias("nb_erreurs"),
              F.round(F.avg("latence_moy_ms"), 1).alias("latence_moy_ms"))
         .orderBy("tenant_id").show())
    print("=== DESCRIBE HISTORY (une version Delta par micro-batch) ===")
    (spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
         .select("version", "timestamp", "operation",
                 F.col("operationMetrics.numTargetRowsInserted").alias("lignes_inserees"),
                 F.col("operationMetrics.numTargetRowsUpdated").alias("lignes_maj"))
         .show(15, truncate=False))

# ============================================================ offsets (checkpoint)
elif ETAPE == "offsets":
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    for nom, chk in [("Silver", CHK_SILVER), ("Gold", CHK_GOLD)]:
        chemin = jvm.org.apache.hadoop.fs.Path(chk + "offsets")
        fs = chemin.getFileSystem(conf)
        if not fs.exists(chemin):
            print(f"{nom} : pas encore de checkpoint"); continue
        lots = sorted(int(f.getPath().getName()) for f in fs.listStatus(chemin)
                      if f.getPath().getName().isdigit())
        commits = jvm.org.apache.hadoop.fs.Path(chk + "commits")
        faits = sorted(int(f.getPath().getName()) for f in fs.listStatus(commits)
                       if f.getPath().getName().isdigit()) if fs.exists(commits) else []
        print(f"\n=== Checkpoint {nom} : {chk} ===")
        print(f"offsets/ : batches {lots[0]} -> {lots[-1]} | commits/ : dernier batch valide = "
              f"{faits[-1] if faits else 'aucun'}")
        for b in lots[-3:]:
            contenu = spark.sparkContext.textFile(f"{chk}offsets/{b}").collect()
            print(f"  offsets/{b} : {contenu[-1]}")

# ============================================================ verif (sans perte ni doublon)
elif ETAPE == "verif":
    silver = spark.read.parquet(SILVER)
    n, n_ids = silver.count(), silver.select("event_id").distinct().count()
    print(f"\nSilver : {n} lignes, {n_ids} event_id distincts -> doublons : {n - n_ids}")

    # Plage d'offsets Kafka couverte par Silver, partition par partition
    plage = (silver.groupBy("partition")
             .agg(F.min("offset").alias("debut"), F.max("offset").alias("fin"))
             .orderBy("partition").collect())
    debut = {"events": {str(r.partition): r.debut for r in plage}}
    fin = {"events": {str(r.partition): r.fin + 1 for r in plage}}     # fin exclusive
    print("Plage d'offsets Kafka couverte :", {r.partition: (r.debut, r.fin) for r in plage})

    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", "kafka:29092")
             .option("subscribe", "events")
             .option("startingOffsets", json.dumps(debut))
             .option("endingOffsets", json.dumps(fin))
             .load()
             .select(F.from_json(F.col("value").cast("string"), schema_events).alias("e"),
                     F.col("timestamp").alias("kafka_time"))
             .select("e.event_id", "e.event_time", "kafka_time"))
    n_kafka = kafka.count()
    ids_kafka = kafka.select("event_id").distinct()
    n_ids_kafka = ids_kafka.count()
    manquants = ids_kafka.join(silver.select("event_id"), "event_id", "left_anti")
    n_manq = manquants.count()
    print(f"Kafka (meme plage) : {n_kafka} messages, {n_ids_kafka} event_id distincts "
          f"(doublons envoyes par le producteur : {n_kafka - n_ids_kafka})")
    print(f"event_id presents dans Kafka mais absents de Silver : {n_manq}")
    retard_min, exemple = None, None
    if n_manq:
        retard = (kafka.join(manquants, "event_id")
                  .withColumn("retard_min",
                              F.round((F.col("kafka_time").cast("long")
                                       - F.col("event_time").cast("long")) / 60, 1)))
        print("Detail des absents (attendu : evenements trop en retard, rejetes par le watermark) :")
        retard.dropDuplicates(["event_id"]).orderBy("retard_min").show(10, truncate=False)
        retard_min = retard.agg(F.min('retard_min')).first()[0]
        print(f"retard minimum des absents : {retard_min} min")
        ex = retard.orderBy("retard_min", "event_id").first()
        exemple = {"event_id": ex.event_id, "heure": f"{ex.event_time:%H:%M:%S}",
                   "arrivee": f"{ex.kafka_time:%H:%M:%S}", "retard_min": ex.retard_min}

    # resultat enregistre pour l'interface Django (tableau de bord)
    preuve = {"origine": "verif", "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "messages": n_kafka, "doublons_kafka": n_kafka - n_ids_kafka, "absents": n_manq,
              "silver": n, "doublons_silver": n - n_ids, "retard_min_absents": retard_min, "exemple": exemple}
    sortie = "/home/jovyan/jobs/sorties/preuve_streaming.json"
    with open(sortie, "w", encoding="utf-8") as f:
        json.dump(preuve, f, ensure_ascii=False, indent=2)
    print(f"preuve enregistree : {sortie}")

else:
    sys.exit("Etapes : pipeline | fenetres tumbling|sliding|session | gold | offsets | verif")
