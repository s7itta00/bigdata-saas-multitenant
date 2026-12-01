"""
Partie 4 - Structured Streaming depuis Kafka (topic "events")

Pre-requis : le producteur tourne dans un autre terminal :
    python data/producer.py --mode kafka --rate 20

Lancement depuis Windows, une etape a la fois :
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py brut
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py comptage
    docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py watermark
Arret : Ctrl+C

  brut      -> questions 1 a 4 : lecture Kafka, from_json, sink console (append)
               + ecriture en parallele des JSON bruts dans lake/bronze/events_raw/
  comptage  -> question 5 : nombre d'evenements par tenant et par statut (complete)
  watermark -> question 6 : fenetres de 5 min avec watermark de 10 min,
               evenements en retard et lignes rejetees par le watermark
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, TimestampType)

ETAPE = sys.argv[1] if len(sys.argv) > 1 else "brut"
LAKE = "s3a://lake"
TRIGGER = "10 seconds"                 # un micro-batch toutes les 10 s

spark = (SparkSession.builder
         .appName(f"Partie4_Streaming_{ETAPE}")
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.sql.shuffle.partitions", "4")          # 4 au lieu de 200 : petit volume
         # packages Kafka + S3A passes par lancer.sh (--packages)
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Meme schema explicite qu'en Partie 3 (13 colonnes)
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

# ---------------------------------------------------------------- 1) source Kafka
kafka_df = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", "events")
            .option("startingOffsets", "latest")     # on lit ce qui arrive a partir de maintenant
            .load())
# colonnes Kafka : key, value (binaire), topic, partition, offset, timestamp, timestampType

# ---------------------------------------------------------------- 2) from_json
events = (kafka_df
          .select(F.col("partition"), F.col("offset"),
                  F.col("timestamp").alias("kafka_time"),          # heure d'arrivee dans Kafka
                  F.from_json(F.col("value").cast("string"), schema_events).alias("e"))
          .select("partition", "offset", "kafka_time", "e.*"))


def suivre(queries):
    """Affiche un resume d'une ligne par micro-batch (en plus du sink console)."""
    vus = {}
    try:
        while any(q.isActive for q in queries):
            for q in queries:
                p = q.lastProgress
                if p and vus.get(q.name) != p["batchId"]:
                    vus[q.name] = p["batchId"]
                    ligne = (f">>> [{q.name}] batch {p['batchId']} : {p['numInputRows']} lignes lues, "
                             f"{p.get('processedRowsPerSecond', 0):.1f} lignes/s")
                    wm = p.get("eventTime", {}).get("watermark")
                    if wm:
                        drop = sum(s.get("numRowsDroppedByWatermark", 0)
                                   for s in p.get("stateOperators", []))
                        ligne += f" | watermark = {wm} | rejetees par le watermark : {drop}"
                    print(ligne, flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        print(">>> Ctrl+C : arret des requetes", flush=True)
        for q in queries:
            try:
                q.stop()
            except Exception:
                pass          # le SparkContext peut deja etre arrete par le signal


if ETAPE == "brut":
    # 3) flux brut dans la console (append : seules les nouvelles lignes)
    console = (events
               .select("partition", "offset", "tenant_id", "event_type", "status",
                       "latency_ms", "event_time")
               .writeStream.queryName("console_brut")
               .format("console")
               .outputMode("append")
               .option("truncate", "false").option("numRows", 8)
               .trigger(processingTime=TRIGGER)
               .start())
    # 4) en parallele : JSON bruts dans la couche Bronze, avec son propre checkpoint
    bronze = (events
              .withColumn("date", F.to_date("event_time"))
              .writeStream.queryName("bronze_json")
              .format("json")
              .outputMode("append")
              .option("path", f"{LAKE}/bronze/events_raw/")
              .option("checkpointLocation", f"{LAKE}/checkpoints/partie4_bronze/")
              .partitionBy("date")
              .trigger(processingTime=TRIGGER)
              .start())
    suivre([console, bronze])

elif ETAPE == "comptage":
    # 5) nombre d'evenements par tenant et par statut, table complete a chaque batch
    comptage = (events
                .groupBy("tenant_id", "status")
                .count()
                .orderBy("tenant_id", "status")
                .writeStream.queryName("comptage_tenant_statut")
                .format("console")
                .outputMode("complete")
                .option("truncate", "false").option("numRows", 40)
                .trigger(processingTime=TRIGGER)
                .start())
    suivre([comptage])

elif ETAPE == "watermark":
    # 6) watermark de 10 min sur event_time + fenetres de 5 min
    avec_retard = events.withColumn(
        "retard_min",
        F.round((F.col("kafka_time").cast("long") - F.col("event_time").cast("long")) / 60, 1))

    fenetres = (avec_retard
                .withWatermark("event_time", "10 minutes")
                .groupBy(F.window("event_time", "5 minutes"), "status")
                .count()
                .writeStream.queryName("fenetres_watermark")
                .format("console")
                .outputMode("update")          # seules les fenetres modifiees sont affichees
                .option("truncate", "false").option("numRows", 30)
                .trigger(processingTime=TRIGGER)
                .start())

    # evenements arrives avec plus de 5 min de retard : exemples pour le rapport
    retards = (avec_retard
               .filter(F.col("retard_min") > 5)
               .select("event_id", "tenant_id", "event_time", "kafka_time", "retard_min")
               .writeStream.queryName("evenements_en_retard")
               .format("console")
               .outputMode("append")
               .option("truncate", "false")
               .trigger(processingTime=TRIGGER)
               .start())
    suivre([fenetres, retards])

else:
    sys.exit(f"Etape inconnue : {ETAPE} (choisir brut, comptage ou watermark)")
