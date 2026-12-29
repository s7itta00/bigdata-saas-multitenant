import http.client
import socket
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from django.conf import settings
from django.shortcuts import render
from django.views.decorators.http import require_GET

from . import donnees

# Resultats de la verification « verif » (Partie 5) du 1er decembre 2026 : capture 40.
PREUVE = {"messages": 25770, "doublons": 436, "retards": 199, "silver": 25135}

CAS = [("U-01-0072", "Un rôle dans une autre entreprise"), ("U-07-0117", "10 rôles à la fois"),
       ("U-04-0129", "Compte désactivé, mais encore utilisé"), ("U-01-0009", "Un utilisateur ordinaire")]

SERVICES = [("Spark Master", 8080, "http://localhost:8080", "Le chef du cluster : montre les 2 Workers."),
            ("Jobs Spark", 4040, "http://localhost:4040", "Jobs, stages et DAG. Ouvert seulement pendant un calcul Spark."),
            ("Jupyter", 8888, "http://localhost:8888", "Les notebooks des Parties 1 à 3 (token : bigdata)."),
            ("MinIO", 9090, "http://localhost:9090", "Les fichiers Bronze, Silver et Gold."),
            ("Kafka", 9092, None, "La file des événements. Pas de page web.")]


@require_GET
def accueil(request):
    t = donnees.tenants()
    return render(request, "accueil.html", {
        "total": sum(x["total"] for x in t), "nb_tenants": len(t), "nb_alertes": len(donnees.alertes()),
        "preuve": PREUVE})


@require_GET
def tenants(request):
    return render(request, "tenants.html", {"tenants": donnees.tenants()})


@require_GET
def temps_reel(request):
    return render(request, "temps_reel.html", {"p": PREUVE})


@require_GET
def graphe(request):
    demande = request.GET.get("u", CAS[0][0]).strip().upper()
    fiche = donnees.fiche_utilisateur(demande)
    m = donnees.metriques_graphe()["par_tenant"]
    return render(request, "graphe.html", {
        "demande": demande, "fiche": fiche, "cas": CAS, "ids": donnees.identifiants_utilisateurs(),
        "nb_users": sum(x["nb_users"] for x in m), "nb_roles": sum(x["nb_roles"] for x in m),
        "nb_ressources": sum(x["nb_resources"] for x in m)})


@require_GET
def alertes(request):
    toutes = donnees.alertes()
    choix = {k: request.GET.get(k, "") for k in ("gravite", "code", "tenant")}
    lignes = [a for a in toutes if all(not v or a[k] == v for k, v in choix.items())]
    par_gravite = Counter(a["gravite"] for a in toutes)
    return render(request, "alertes.html", {
        "lignes": lignes, "total": len(toutes), "choix": choix, "regles": donnees.REGLES.items(),
        "gravites": [(g, par_gravite[g]) for g in donnees.GRAVITES],
        "tenants": [t["id"] for t in donnees.tenants()]})


def _ouvert(port, web):
    """Docker garde le port 4040 ouvert meme sans application Spark : pour une page web,
    il faut donc une vraie reponse HTTP, pas seulement une connexion."""
    try:
        if not web:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
        try:
            c.request("GET", "/")
            c.getresponse()
            return True
        finally:
            c.close()
    except (OSError, http.client.HTTPException):
        return False


@require_GET
def cluster(request):
    with ThreadPoolExecutor() as pool:
        etats = list(pool.map(lambda s: _ouvert(s[1], bool(s[2])), SERVICES))
    services = [{"nom": n, "port": p, "url": u, "texte": d, "ok": ok} for (n, p, u, d), ok in zip(SERVICES, etats)]
    return render(request, "cluster.html", {"services": services, "nb_ok": sum(etats),
                                             "dossier": settings.BASE_DIR.parent})
