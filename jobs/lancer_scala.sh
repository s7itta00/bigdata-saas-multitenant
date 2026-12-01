#!/bin/bash
# Lance un script Scala (GraphX) avec spark-shell sur le cluster.
# Usage (depuis Windows) :
#   docker exec -it jupyter bash /home/jovyan/jobs/lancer_scala.sh partie6_graphx.scala
cd /home/jovyan/jobs
FILTRE='^:: |#.*from (central|repo-1|local-m2-cache)|added as a remote repository|modules in use|^\s+(found|confs|---|\||downloading|\[SUCCESSFUL|[0-9]+ artifacts)|Ivy Default|The jars for|retrieving|loading settings|^$'
exec /usr/local/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --name Partie6_GraphX_Scala \
  --driver-memory 768m \
  --conf spark.executor.memory=768m \
  --conf spark.cores.max=2 \
  --conf spark.executor.cores=2 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.driver.host=jupyter \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.jars.ivy=/home/jovyan/.ivy2 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --driver-java-options "-Dlog4j.configurationFile=file:/home/jovyan/jobs/log4j2.properties" \
  -i "$1" \
  > >(grep --line-buffered -v -E "$FILTRE") 2> >(grep --line-buffered -v -E "$FILTRE" >&2)
