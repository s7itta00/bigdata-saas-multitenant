#!/bin/bash
# Lance un script PySpark du dossier jobs/ sur le cluster, avec les packages necessaires.
# Usage (depuis Windows) :
#   docker exec -it jupyter bash /home/jovyan/jobs/lancer.sh partie4_streaming.py brut
# Arret propre : Ctrl+C
cd /home/jovyan/jobs
SCRIPT="$1"; shift

PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"   # source Kafka (Parties 4 et 5)
PACKAGES="$PACKAGES,org.apache.hadoop:hadoop-aws:3.3.4"        # acces S3A a MinIO
PACKAGES="$PACKAGES,io.delta:delta-spark_2.12:3.2.0"           # Delta Lake (Partie 5, couche Gold)
[ -n "$EXTRA_PACKAGES" ] && PACKAGES="$PACKAGES,$EXTRA_PACKAGES"

# Memoire volontairement reduite : la VM Docker ne dispose que d'environ 3,6 Go.
# Une seule application Spark a la fois. CORES_MAX=2 -> un seul Executor (Partie 6).
CORES_MAX="${CORES_MAX:-4}"
# lignes de telechargement Ivy masquees pour garder la sortie console lisible
FILTRE='^:: |#.*from (central|repo-1|local-m2-cache)|added as a remote repository|modules in use|^\s+(found|confs|---|\||downloading|\[SUCCESSFUL|[0-9]+ artifacts)|Ivy Default|The jars for|retrieving|loading settings|^$'

exec /usr/local/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory 768m \
  --conf spark.executor.memory=768m \
  --conf spark.cores.max=$CORES_MAX \
  --conf spark.executor.cores=2 \
  --conf spark.sql.shuffle.partitions=4 \
  --packages "$PACKAGES" \
  --repositories https://repos.spark-packages.org \
  --conf spark.jars.ivy=/home/jovyan/.ivy2 \
  --driver-java-options "-Dlog4j.configurationFile=file:/home/jovyan/jobs/log4j2.properties" \
  "$SCRIPT" "$@"   > >(grep --line-buffered -v -E "$FILTRE")   2> >(grep --line-buffered -v -E "$FILTRE" >&2)
