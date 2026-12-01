"""
Partie 6 (1/2) - Analyse du graphe utilisateurs-roles-ressources avec GraphFrames (PySpark)

Lancement depuis Windows (une seule application Spark a la fois) :
    docker compose stop kafka minio-console      # libere de la memoire (inutiles ici)
    docker exec -it -e CORES_MAX=2 -e EXTRA_PACKAGES=graphframes:graphframes:0.8.3-spark3.5-s_2.12 jupyter bash /home/jovyan/jobs/lancer.sh partie6_graphframes.py

Entrees  : data/graph/*.json (sommets et aretes fournis)
           lake/silver/events_history/ (Parquet du Jalon 1) -> aretes ACCESSED
Sorties  : lake/silver/graph/{vertices,edges}/          (Parquet, relu par GraphX en Scala)
           lake/gold/graph_analysis/<table>/tenant_id=.. (indicateurs, motifs, anomalies)
           jobs/sorties/partie6_sous_graphe.png         (visualisation d'un sous-graphe)
           jobs/sorties/graph_metrics_dashboard.json    (metriques pour le dashboard Next.js)

Versions : Spark 3.5.0, Scala 2.12, GraphFrames 0.8.3-spark3.5-s_2.12 (depot spark-packages).
"""
import json
import os
import time

from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, BooleanType)

GRAPH_DIR = "/home/jovyan/data/graph"
SORTIES = "/home/jovyan/jobs/sorties"
LAKE = "s3a://lake"
GOLD = f"{LAKE}/gold/graph_analysis"
os.makedirs(SORTIES, exist_ok=True)

# Seuils explicites des regles d'alerte (justifies dans le rapport)
SEUIL_NB_ROLES = 4          # un humain a 1 role principal + 0 a 2 roles secondaires -> 4 = anormal
SEUIL_PRIVILEGE = 3         # privilege_level >= 3 : admin / owner / manager...
SEUIL_EXPOSITION = 0.50     # ressource sensible accessible a plus de 50 % des utilisateurs du tenant
SEUIL_REFUS = 5             # >= 5 acces refuses (DENIED) d'un utilisateur sur une meme ressource
SEUIL_EXPORTS = 10          # >= 10 exports de ressources sensibles par un compte de service

spark = (SparkSession.builder
         .appName("Partie6_GraphFrames")
         .config("spark.driver.host", "jupyter")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
from graphframes import GraphFrame          # disponible grace a --packages graphframes:...

chrono = {}


def titre(txt):
    print(f"\n{'=' * 90}\n{txt}\n{'=' * 90}", flush=True)


def lire_jsonl(nom, schema):
    """Les fichiers sont sur le driver : lecture en Python puis createDataFrame (petit volume)."""
    with open(os.path.join(GRAPH_DIR, nom), encoding="utf-8") as f:
        lignes = [json.loads(l) for l in f if l.strip()]
    cols = [c.name for c in schema.fields]
    return spark.createDataFrame([tuple(r.get(c) for c in cols) for r in lignes], schema)


S = StringType()
# ------------------------------------------------------------------ 1) preparation des donnees
titre("1) Preparation : sommets (users, roles, resources) et aretes (HAS_ROLE, CAN_ACCESS, ACCESSED)")
users = lire_jsonl("users.json", StructType([
    StructField("id", S), StructField("tenant_id", S), StructField("type", S), StructField("name", S),
    StructField("department", S), StructField("is_service_account", BooleanType()),
    StructField("status", S), StructField("created_at", S)]))
roles = lire_jsonl("roles.json", StructType([
    StructField("id", S), StructField("tenant_id", S), StructField("type", S), StructField("name", S),
    StructField("privilege_level", IntegerType())]))
resources = lire_jsonl("resources.json", StructType([
    StructField("id", S), StructField("tenant_id", S), StructField("type", S), StructField("name", S),
    StructField("resource_type", S), StructField("sensitivity", S)]))

vertices = (users.unionByName(roles, allowMissingColumns=True)
                 .unionByName(resources, allowMissingColumns=True)
                 .drop("created_at")
                 .cache())

has_role = lire_jsonl("has_role.json", StructType([
    StructField("src", S), StructField("dst", S), StructField("relationship", S),
    StructField("tenant_id", S), StructField("granted_at", S)]))
can_access = lire_jsonl("can_access.json", StructType([
    StructField("src", S), StructField("dst", S), StructField("relationship", S),
    StructField("permission", S), StructField("tenant_id", S)]))

# ACCESSED (user -> resource) : construit a partir des evenements du Jalon 1 (Silver)
evts = spark.read.parquet(f"{LAKE}/silver/events_history/")
accessed = (evts.filter(F.col("resource_id").isNotNull())
            .groupBy(F.col("user_id").alias("src"), F.col("resource_id").alias("dst"), "tenant_id")
            .agg(F.count("*").alias("nb_acces"),
                 F.sum(F.when(F.col("status") == "DENIED", 1).otherwise(0)).alias("nb_refus"),
                 F.sum(F.when(F.col("event_type") == "EXPORT", 1).otherwise(0)).alias("nb_exports"))
            .withColumn("relationship", F.lit("ACCESSED")))

edges = (has_role.unionByName(can_access, allowMissingColumns=True)
                 .unionByName(accessed, allowMissingColumns=True)
                 .cache())
print(f"Sommets : {vertices.count()} | aretes : {edges.count()}")
vertices.groupBy("type").count().orderBy("type").show()
edges.groupBy("relationship").count().orderBy("relationship").show()

# ------------------------------------------------------------------ controles d'identifiants
titre("Controle des identifiants : unicite et coherence avec tenant_id (pas de collision entre tenants)")
doublons = vertices.groupBy("id").agg(F.countDistinct("tenant_id").alias("nb_tenants"),
                                      F.count("*").alias("n")).filter("n > 1")
code_id = F.regexp_extract("id", r"^[A-Z]+-(\d+)-", 1)
incoherents = vertices.filter(code_id != F.substring("tenant_id", 3, 2))
print(f"identifiants en double : {doublons.count()} | "
      f"identifiants dont le code tenant ne correspond pas a tenant_id : {incoherents.count()}")

orphelines = (edges.join(vertices.select(F.col("id").alias("src")), "src", "left_anti")
                   .unionByName(edges.join(vertices.select(F.col("id").alias("dst")), "dst", "left_anti")))
print(f"aretes orphelines (extremite absente du referentiel) : {orphelines.count()}")
orphelines.select("relationship", "src", "dst", "tenant_id").show(truncate=False)

# ------------------------------------------------------------------ 2) GraphFrame + comptages par tenant
titre("2) GraphFrame(vertices, edges) : nombres de sommets et d'aretes par tenant")
edges_ok = edges.join(orphelines.select("src", "dst", "relationship"),
                      ["src", "dst", "relationship"], "left_anti")      # graphe sans aretes orphelines
g = GraphFrame(vertices, edges_ok)

par_tenant_v = vertices.groupBy("tenant_id").pivot("type", ["user", "role", "resource"]).count()
par_tenant_e = edges_ok.groupBy("tenant_id").pivot(
    "relationship", ["HAS_ROLE", "CAN_ACCESS", "ACCESSED"]).count()
metriques = (par_tenant_v.join(par_tenant_e, "tenant_id")
             .withColumnRenamed("user", "nb_users").withColumnRenamed("role", "nb_roles")
             .withColumnRenamed("resource", "nb_resources")
             .orderBy("tenant_id").cache())
metriques.show(truncate=False)

titre("Isolation des tenants : aretes dont la source et la destination appartiennent a des tenants differents")
ext = (g.triplets
       .filter(F.col("src.tenant_id") != F.col("dst.tenant_id"))
       .select(F.col("edge.relationship").alias("relation"),
               F.col("src.id").alias("source"), F.col("src.tenant_id").alias("tenant_source"),
               F.col("dst.id").alias("destination"), F.col("dst.tenant_id").alias("tenant_destination"),
               F.col("dst.sensitivity").alias("sensibilite"))
       .cache())
print(f"aretes inter-tenant : {ext.count()} sur {edges_ok.count()}")
ext.orderBy("relation", "source").show(truncate=False)

# ------------------------------------------------------------------ 3) motifs + degres
titre("3) Motif find() : chaines utilisateur -[HAS_ROLE]-> role -[CAN_ACCESS]-> ressource")
t0 = time.time()
chaines = (g.find("(u)-[e1]->(r); (r)-[e2]->(s)")
           .filter((F.col("e1.relationship") == "HAS_ROLE") & (F.col("e2.relationship") == "CAN_ACCESS"))
           .select(F.col("u.id").alias("user_id"), F.col("u.tenant_id").alias("tenant_id"),
                   F.col("u.status").alias("statut_user"),
                   F.col("r.id").alias("role_id"), F.col("r.privilege_level").alias("privilege"),
                   F.col("s.id").alias("resource_id"), F.col("s.tenant_id").alias("tenant_ressource"),
                   F.col("s.sensitivity").alias("sensibilite"), F.col("e2.permission").alias("permission"))
           .cache())
nb_chaines = chaines.count()
chrono["motif_find"] = time.time() - t0
print(f"{nb_chaines} chaines trouvees en {chrono['motif_find']:.1f} s ; exemple :")
chaines.show(5, truncate=False)

droits = chaines.select("tenant_id", "user_id", "resource_id", "tenant_ressource", "sensibilite").distinct().cache()
chaines_tenant = (chaines.groupBy("tenant_id")
                  .agg(F.count("*").alias("nb_chaines"),
                       F.countDistinct("user_id").alias("users_avec_droits"),
                       F.countDistinct("resource_id").alias("ressources_atteintes"))
                  .join(droits.groupBy("tenant_id").agg(F.count("*").alias("droits_effectifs")), "tenant_id")
                  .orderBy("tenant_id").cache())
chaines_tenant.show()

titre("Degres : inDegrees / outDegrees (graphe complet)")
t0 = time.time()
degres = (g.vertices.select("id", "tenant_id", "type", "name")
          .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
          .na.fill(0, ["inDegree", "outDegree"])
          .withColumn("degree", F.col("inDegree") + F.col("outDegree"))
          .cache())
degres.count()
chrono["degres"] = time.time() - t0
print(f"degres calcules en {chrono['degres']:.1f} s")

g_roles = GraphFrame(vertices, edges_ok.filter("relationship = 'HAS_ROLE'"))
nb_roles = g_roles.outDegrees.withColumnRenamed("outDegree", "nb_roles")
print("Utilisateurs cumulant le plus de roles (outDegree sur HAS_ROLE) :")
(nb_roles.join(vertices, "id").select("id", "tenant_id", "name", "status", "nb_roles")
         .orderBy(F.desc("nb_roles"), "id").show(8, truncate=False))
print("Repartition du nombre de roles par utilisateur :")
nb_roles.groupBy("nb_roles").count().orderBy("nb_roles").show()

g_acces = GraphFrame(vertices, edges_ok.filter("relationship = 'CAN_ACCESS'"))
print("Ressources les plus accessibles (inDegree sur CAN_ACCESS = nombre de roles qui y donnent acces) :")
(g_acces.inDegrees.join(vertices, "id")
        .select("id", "tenant_id", "resource_type", "sensitivity", "inDegree")
        .orderBy(F.desc("inDegree"), "id").show(8, truncate=False))

# ------------------------------------------------------------------ 6) anomalies (regles explicites)
titre("6) Anomalies : regles a seuils explicites")
users_tenant = metriques.select("tenant_id", "nb_users")
anomalies = []

r1 = (nb_roles.filter(F.col("nb_roles") >= SEUIL_NB_ROLES).join(vertices, "id")
      .select("tenant_id", F.col("id").alias("entite"),
              F.lit("R1_cumul_roles").alias("regle"), F.lit("moyenne").alias("gravite"),
              F.concat(F.lit("titulaire de "), F.col("nb_roles"), F.lit(f" roles (seuil {SEUIL_NB_ROLES})"))
               .alias("motif")))
anomalies.append(r1)

acces_par_user = accessed.groupBy(F.col("src").alias("id")).agg(F.sum("nb_acces").alias("nb_acces"))
r2 = (has_role.join(roles.select(F.col("id").alias("dst"), "privilege_level", F.col("name").alias("role")), "dst")
      .filter(F.col("privilege_level") >= SEUIL_PRIVILEGE)
      .join(users.filter("status = 'disabled'").select(F.col("id").alias("src")), "src")
      .join(acces_par_user.withColumnRenamed("id", "src"), "src", "left").na.fill(0, ["nb_acces"])
      .select("tenant_id", F.col("src").alias("entite"),
              F.lit("R2_compte_desactive_privilegie").alias("regle"),
              F.when(F.col("nb_acces") > 0, "haute").otherwise("moyenne").alias("gravite"),
              F.concat(F.lit("compte desactive, role "), F.col("role"), F.lit(" (niveau "),
                       F.col("privilege_level"), F.lit("), "), F.col("nb_acces"),
                       F.lit(" acces dans l'historique")).alias("motif")))
anomalies.append(r2)

r3 = ext.select(F.col("tenant_source").alias("tenant_id"),
                F.concat_ws(" -> ", "source", "destination").alias("entite"),
                F.lit("R3_lien_inter_tenant").alias("regle"), F.lit("critique").alias("gravite"),
                F.concat(F.col("relation"), F.lit(" vers le tenant "), F.col("tenant_destination"))
                 .alias("motif"))
anomalies.append(r3)

r4 = orphelines.select("tenant_id", F.concat_ws(" -> ", "src", "dst").alias("entite"),
                       F.lit("R4_arete_orpheline").alias("regle"), F.lit("basse").alias("gravite"),
                       F.lit("droit vers une ressource absente du referentiel (supprimee)").alias("motif"))
anomalies.append(r4)

exposition = (droits.filter(F.col("sensibilite").isin("confidential", "restricted"))
              .groupBy("tenant_id", "resource_id", "sensibilite").agg(F.count("*").alias("nb_users_acces"))
              .join(users_tenant, "tenant_id")
              .withColumn("part", F.round(F.col("nb_users_acces") / F.col("nb_users"), 2)))
r5 = (exposition.filter(F.col("part") > SEUIL_EXPOSITION)
      .select("tenant_id", F.col("resource_id").alias("entite"),
              F.lit("R5_ressource_sensible_exposee").alias("regle"), F.lit("moyenne").alias("gravite"),
              F.concat(F.lit("ressource "), F.col("sensibilite"), F.lit(" accessible a "),
                       (F.col("part") * 100).cast("int"), F.lit(" % des utilisateurs")).alias("motif")))
anomalies.append(r5)

r6 = (accessed.filter(F.col("nb_refus") >= SEUIL_REFUS)
      .select("tenant_id", F.concat_ws(" -> ", "src", "dst").alias("entite"),
              F.lit("R6_acces_refuses_repetes").alias("regle"), F.lit("moyenne").alias("gravite"),
              F.concat(F.col("nb_refus"), F.lit(" acces refuses sur la meme ressource")).alias("motif")))
anomalies.append(r6)

r7 = (accessed.join(users.filter("is_service_account").select(F.col("id").alias("src")), "src")
      .join(resources.filter(F.col("sensitivity").isin("confidential", "restricted"))
                     .select(F.col("id").alias("dst")), "dst")
      .groupBy("tenant_id", "src").agg(F.sum("nb_exports").alias("nb_exports"))
      .filter(F.col("nb_exports") >= SEUIL_EXPORTS)
      .select("tenant_id", F.col("src").alias("entite"),
              F.lit("R7_exports_massifs_compte_service").alias("regle"), F.lit("haute").alias("gravite"),
              F.concat(F.col("nb_exports"), F.lit(" exports de ressources sensibles")).alias("motif")))
anomalies.append(r7)

toutes = anomalies[0]
for a in anomalies[1:]:
    toutes = toutes.unionByName(a)
toutes = toutes.cache()
toutes.groupBy("regle", "gravite").count().orderBy("regle").show(truncate=False)
toutes.orderBy("regle", "tenant_id", "entite").show(40, truncate=False)

# ------------------------------------------------------------------ 7) restitution Parquet
titre("7) Exports Parquet : silver/graph (pour GraphX) et gold/graph_analysis (par tenant)")
vertices.write.mode("overwrite").parquet(f"{LAKE}/silver/graph/vertices/")
edges_ok.write.mode("overwrite").parquet(f"{LAKE}/silver/graph/edges/")
sorties = {
    "metriques_tenant": metriques.join(chaines_tenant, "tenant_id", "left"),
    "degres_graphframes": degres,
    "chaines_user_role_ressource": chaines,
    "liens_inter_tenant": ext.withColumnRenamed("tenant_source", "tenant_id"),
    "anomalies": toutes,
}
for nom, df in sorties.items():
    df.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GOLD}/{nom}/")
    print(f"  {GOLD}/{nom}/  ({df.count()} lignes)")

# Metriques pour le tableau de bord Next.js (fichier JSON leger)
dash = {
    "par_tenant": [r.asDict() for r in metriques.join(chaines_tenant, "tenant_id", "left")
                   .orderBy("tenant_id").collect()],
    "anomalies": [r.asDict() for r in toutes.orderBy("regle", "tenant_id").collect()],
    "chronos_graphframes_s": {k: round(v, 2) for k, v in chrono.items()},
}
with open(f"{SORTIES}/graph_metrics_dashboard.json", "w", encoding="utf-8") as f:
    json.dump(dash, f, ensure_ascii=False, indent=2, default=str)
print(f"  {SORTIES}/graph_metrics_dashboard.json")

# ------------------------------------------------------------------ visualisation d'un sous-graphe
titre("Visualisation : voisinage des liens inter-tenant")
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx

# centres = sources des droits inter-tenant (HAS_ROLE / CAN_ACCESS), pas les simples acces
centres = sorted({r.source for r in ext.filter("relation != 'ACCESSED'").collect()})
statique = edges_ok.filter("relationship != 'ACCESSED'").select("src", "dst", "relationship")
voisins = statique.filter(F.col("src").isin(centres) | F.col("dst").isin(centres))
roles_v = sorted({r.dst for r in voisins.filter("relationship = 'HAS_ROLE'").collect()} |
                 {r.src for r in voisins.filter("relationship = 'CAN_ACCESS'").collect()} |
                 {c for c in centres if c.startswith("RL-")})
par_dst = Window.partitionBy("dst").orderBy("src")
par_src = Window.partitionBy("src").orderBy("dst")
aretes_vis = (
    # liens inter-tenant (toujours affiches)
    statique.join(ext.select(F.col("source").alias("src"), F.col("destination").alias("dst")), ["src", "dst"])
    # au plus 6 utilisateurs par role et 4 ressources par role, pour rester lisible
    .unionByName(statique.filter(F.col("dst").isin(roles_v) & (F.col("relationship") == "HAS_ROLE"))
                 .withColumn("k", F.row_number().over(par_dst)).filter("k <= 6").drop("k"))
    .unionByName(statique.filter(F.col("src").isin(roles_v) & (F.col("relationship") == "CAN_ACCESS"))
                 .withColumn("k", F.row_number().over(par_src)).filter("k <= 4").drop("k"))
    # tous les roles des utilisateurs centres (ex. les 4 roles du consultant)
    .unionByName(voisins.filter(F.col("src").isin(centres) & (F.col("relationship") == "HAS_ROLE")))
    .distinct().collect())
ids = {a.src for a in aretes_vis} | {a.dst for a in aretes_vis}
info = {r.id: r for r in vertices.filter(F.col("id").isin(list(ids))).collect()}

G = nx.DiGraph()
for a in aretes_vis:
    if a.src in info and a.dst in info:
        G.add_edge(a.src, a.dst, inter=info[a.src].tenant_id != info[a.dst].tenant_id)
tenants_vis = sorted({info[n].tenant_id for n in G.nodes})
palette = ["#2a6fdb", "#e8a33d", "#3aa676", "#c2185b", "#7e57c2", "#00838f"]
couleur = {t: palette[i % len(palette)] for i, t in enumerate(tenants_vis)}
forme = {"user": "o", "role": "s", "resource": "^"}
pos = nx.spring_layout(G, seed=7, k=0.9)
fig, ax = plt.subplots(figsize=(13, 9))
for typ, mk in forme.items():
    nodes = [n for n in G.nodes if info[n].type == typ]
    nx.draw_networkx_nodes(G, pos, nodelist=nodes, node_shape=mk, ax=ax, node_size=520,
                           node_color=[couleur[info[n].tenant_id] for n in nodes], edgecolors="#222")
normales = [(u, v) for u, v, d in G.edges(data=True) if not d["inter"]]
inter = [(u, v) for u, v, d in G.edges(data=True) if d["inter"]]
nx.draw_networkx_edges(G, pos, edgelist=normales, ax=ax, edge_color="#9aa0a6", arrows=True, arrowsize=10)
nx.draw_networkx_edges(G, pos, edgelist=inter, ax=ax, edge_color="#d32f2f", width=2.6, arrows=True,
                       arrowsize=16)
nx.draw_networkx_labels(G, pos, ax=ax, font_size=7)
for t in tenants_vis:
    ax.scatter([], [], c=couleur[t], label=f"tenant {t}", s=80)
for typ, mk in forme.items():
    ax.scatter([], [], c="#bbb", marker=mk, label=typ, s=80, edgecolors="#222")
ax.plot([], [], c="#d32f2f", lw=2.6, label="lien inter-tenant")
ax.legend(loc="lower left", fontsize=8, frameon=True)
ax.set_title("Sous-graphe autour des droits inter-tenant (consultant et role mal configure)\n"
             "echantillon : 6 utilisateurs et 4 ressources au plus par role")
ax.axis("off")
fig.tight_layout()
fig.savefig(f"{SORTIES}/partie6_sous_graphe.png", dpi=130)
print(f"  {SORTIES}/partie6_sous_graphe.png ({G.number_of_nodes()} sommets, {G.number_of_edges()} aretes)")

titre("Temps d'execution GraphFrames")
for k, v in chrono.items():
    print(f"  {k:12s} : {v:.2f} s")
spark.stop()
