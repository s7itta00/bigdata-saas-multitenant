// Partie 6 (2/2) - GraphX en Scala sur le meme graphe multi-tenant
//
// Pre-requis : partie6_graphframes.py a ecrit lake/silver/graph/{vertices,edges}/ (Parquet)
// Lancement depuis Windows :
//   docker exec -it jupyter bash /home/jovyan/jobs/lancer_scala.sh partie6_graphx.scala
//
// Versions : Spark 3.5.0, Scala 2.12.18 (spark-shell), GraphX 3.5.0 (inclus dans Spark)

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._

spark.sparkContext.setLogLevel("ERROR")
val LAKE = "s3a://lake"
val GOLD = s"$LAKE/gold/graph_analysis"
def titre(t: String): Unit = println(s"\n${"=" * 90}\n$t\n${"=" * 90}")
def chrono[T](f: => T): (T, Double) = { val t0 = System.nanoTime; val r = f; (r, (System.nanoTime - t0) / 1e9) }

// ---------------------------------------------------------------- 1) lecture + VertexId (Long)
titre("1) Lecture des Parquet et attribution d'un VertexId numerique (Long) a chaque sommet")
val verticesDF = spark.read.parquet(s"$LAKE/silver/graph/vertices/")
val edgesDF = spark.read.parquet(s"$LAKE/silver/graph/edges/")

// VertexId stable : rang de l'identifiant texte dans l'ordre alphabetique (zipWithIndex sur RDD trie)
val idMap: DataFrame = verticesDF.select("id").distinct().orderBy("id").rdd
  .zipWithIndex().map { case (Row(id: String), vid) => (id, vid) }
  .toDF("id", "vid").cache()
println(s"sommets : ${idMap.count()} VertexId uniques (0 a ${idMap.count() - 1})")

val vRows = verticesDF.join(idMap, "id").select("vid", "id", "tenant_id", "type")
val vertices: RDD[(VertexId, (String, String, String))] = vRows.rdd.map(r =>
  (r.getAs[Long]("vid"), (r.getAs[String]("id"), r.getAs[String]("tenant_id"), r.getAs[String]("type"))))

val eRows = edgesDF
  .join(idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "src_vid"), "src")
  .join(idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dst_vid"), "dst")
val edges: RDD[Edge[String]] = eRows.rdd.map(r =>
  Edge(r.getAs[Long]("src_vid"), r.getAs[Long]("dst_vid"), r.getAs[String]("relationship")))

val graph: Graph[(String, String, String), String] = Graph(vertices, edges).cache()
println(s"Graph(verticesRDD, edgesRDD) : ${graph.vertices.count()} sommets, ${graph.edges.count()} aretes")

// ---------------------------------------------------------------- degres du graphe complet
titre("Degres GraphX (graphe complet) et comparaison avec GraphFrames")
val (degresDF, tDegres) = chrono {
  val df = graph.outerJoinVertices(graph.inDegrees) { (_, a, d) => (a, d.getOrElse(0)) }
    .outerJoinVertices(graph.outDegrees) { (_, a, d) => (a._1, a._2, d.getOrElse(0)) }
    .vertices.map { case (vid, ((id, tenant, typ), in, out)) => (vid, id, tenant, typ, in, out, in + out) }
    .toDF("vid", "id", "tenant_id", "type", "inDegree_graphx", "outDegree_graphx", "degree_graphx").cache()
  df.count()                                               // force le calcul pour le chronometre
  df
}
println(f"degres calcules en $tDegres%.2f s")
println(s"remarque : graph.degrees ne renvoie que les sommets de degre > 0 : " +
  s"${graph.degrees.count()} sommets sur ${graph.vertices.count()}")

val gf = spark.read.parquet(s"$GOLD/degres_graphframes/")
  .select(col("id"), col("inDegree").as("inDegree_graphframes"),
          col("outDegree").as("outDegree_graphframes"), col("degree").as("degree_graphframes"))
val comparaison = degresDF.join(gf, "id")
  .withColumn("ecart", abs(col("degree_graphx") - col("degree_graphframes"))).cache()
println(s"sommets compares : ${comparaison.count()} | ecarts de degre : ${comparaison.filter("ecart > 0").count()}")
val tenantComp = "T-03"
println(s"Exemple sur le sous-graphe du tenant $tenantComp (10 plus hauts degres) :")
comparaison.filter(col("tenant_id") === tenantComp)
  .select("id", "type", "inDegree_graphx", "inDegree_graphframes", "outDegree_graphx",
          "outDegree_graphframes", "degree_graphx", "degree_graphframes")
  .orderBy(desc("degree_graphx"), col("id")).show(10, false)

// ---------------------------------------------------------------- algorithmes par tenant
titre("Par tenant : degres, connectedComponents et pageRank sur le sous-graphe du tenant")
val tenants = verticesDF.select("tenant_id").distinct().orderBy("tenant_id").as[String].collect()
case class MetTenant(tenant_id: String, sommets: Long, aretes: Long, degre_max: Int, degre_moyen: Double,
                     nb_composantes: Long, plus_grande_composante: Long, sommets_isoles: Long,
                     top_pagerank: String, pagerank_max: Double, duree_s: Double)
case class PrSommet(tenant_id: String, id: String, `type`: String, pagerank: Double, composante: Long)

val resultats = scala.collection.mutable.ArrayBuffer[MetTenant]()
val pageranks = scala.collection.mutable.ArrayBuffer[PrSommet]()
for (t <- tenants) {
  val (met, duree) = chrono {
    // sous-graphe du tenant : les deux extremites doivent appartenir au tenant
    val sg = graph.subgraph(epred = tr => tr.srcAttr._2 == t && tr.dstAttr._2 == t,
                            vpred = (_, a) => a._2 == t).cache()
    val nbV = sg.vertices.count(); val nbE = sg.edges.count()
    val deg = sg.degrees.map(_._2)
    val degMax = if (deg.isEmpty()) 0 else deg.max()
    val degMoy = 2.0 * nbE / nbV
    val cc = sg.connectedComponents().vertices            // (vid, plus petit vid de la composante)
    val tailles = cc.map { case (_, c) => (c, 1L) }.reduceByKey(_ + _).values.collect()
    val isoles = nbV - sg.degrees.count()
    val pr = sg.pageRank(0.0001).vertices                  // (vid, score)
    val top = pr.join(sg.vertices).join(cc)
      .map { case (_, ((score, (id, _, typ)), comp)) => PrSommet(t, id, typ, score, comp) }.collect()
    pageranks ++= top
    val best = top.maxBy(_.pagerank)
    sg.unpersist()
    (nbV, nbE, degMax, degMoy, tailles.length.toLong, tailles.max, isoles, best)
  }
  val (nbV, nbE, degMax, degMoy, nbCc, maxCc, isoles, best) = met
  resultats += MetTenant(t, nbV, nbE, degMax, math.round(degMoy * 100) / 100.0, nbCc, maxCc, isoles,
                         s"${best.id} (${best.`type`})", math.round(best.pagerank * 100) / 100.0,
                         math.round(duree * 100) / 100.0)
  println(f"  $t%-5s : $nbV%5d sommets, $nbE%5d aretes, $nbCc%3d composantes, pagerank max ${best.id} ($duree%.1f s)")
}
val metDF = resultats.toSeq.toDF()
metDF.show(false)

println("Top 3 PageRank par tenant (centralite = sommet par lequel passent beaucoup de droits,")
println("pas une preuve d'acces frauduleux) :")
val prDF = pageranks.toSeq.toDF()
prDF.withColumn("rang", row_number().over(
    org.apache.spark.sql.expressions.Window.partitionBy("tenant_id").orderBy(desc("pagerank"))))
  .filter("rang <= 3").withColumn("pagerank", round(col("pagerank"), 2))
  .orderBy("tenant_id", "rang").show(36, false)

// ---------------------------------------------------------------- exports Parquet par tenant
titre("Exports Parquet : gold/graph_analysis/graphx_* (partitionnes par tenant)")
metDF.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$GOLD/graphx_metriques_tenant/")
prDF.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$GOLD/graphx_pagerank_composantes/")
comparaison.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$GOLD/comparaison_degres/")
println(s"  $GOLD/graphx_metriques_tenant/\n  $GOLD/graphx_pagerank_composantes/\n  $GOLD/comparaison_degres/")
println(f"\nTemps GraphX : degres graphe complet $tDegres%.2f s, algorithmes par tenant " +
  f"${resultats.map(_.duree_s).sum}%.1f s au total")
System.exit(0)
