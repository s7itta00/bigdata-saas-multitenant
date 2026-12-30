import http.client
import socket
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from django.conf import settings
from django.http import Http404, JsonResponse
from django.shortcuts import render
from django.views.decorators.http import require_GET

from . import donnees, gold

CAS = [("U-01-0072", "Un rôle dans une autre entreprise"), ("U-07-0117", "10 rôles à la fois"),
       ("U-04-0129", "Compte désactivé, mais encore utilisé"), ("U-01-0009", "Un utilisateur ordinaire")]

STATIQUES = settings.BASE_DIR / "projet" / "static"

SERVICES = [("Spark Master", 8080, "http://localhost:8080", "Le chef du cluster : montre les 2 Workers."),
            ("Jobs Spark", 4040, "http://localhost:4040", "Jobs, stages et DAG. Ouvert seulement pendant un calcul Spark."),
            ("Jupyter", 8888, "http://localhost:8888", "Les notebooks des Parties 1 à 3 (token : bigdata)."),
            ("MinIO", 9090, "http://localhost:9090", "Les fichiers Bronze, Silver et Gold."),
            ("Kafka", 9092, None, "La file des événements. Pas de page web.")]


def _version():
    """Change a chaque modification d'un script ou du style : le navigateur ne garde pas l'ancien."""
    return str(max(int(f.stat().st_mtime) for f in STATIQUES.iterdir()))


def _barres(paires):
    """(nom, valeur, texte) -> barres dont la plus longue occupe toute la place."""
    maxi = max(valeur for _, valeur, _ in paires)
    return [{"nom": nom, "texte": texte, "largeur": round(100 * valeur / maxi)} for nom, valeur, texte in paires]


@require_GET
def tableau(request):
    t, alertes, m = donnees.tenants(), donnees.alertes(), donnees.metriques_graphe()["par_tenant"]
    total, ok, erreurs = (sum(x[k] for x in t) for k in ("total", "ok", "erreurs"))
    offres = sorted(donnees.erreurs_par_offre().items(), key=lambda o: -o[1])
    par_regle, par_gravite = Counter(a["regle"] for a in alertes), Counter(a["gravite"] for a in alertes)
    demande = request.GET.get("u", CAS[0][0]).strip().upper()
    ids_tenants = [x["id"] for x in t]
    choisie = request.GET.get("t", "")
    return render(request, "tableau.html", {
        "choisie": choisie if choisie in ids_tenants else ids_tenants[0],
        "v": _version(),
        "tenants": t, "noms": {x["id"]: x["nom"] for x in t}, "preuve": donnees.preuve(), "alertes": alertes,
        "total": total, "taux_ok": round(100 * ok / total, 1), "erreurs": erreurs,
        "offres": _barres([(o, taux, f"{taux:.2f} %".replace(".", ",")) for o, taux in offres]),
        "regles": _barres([(r, nb, str(nb)) for r, nb in par_regle.most_common()]),
        "gravites": [(g, par_gravite[g]) for g in donnees.GRAVITES],
        "demande": demande, "fiche": donnees.fiche_utilisateur(demande), "cas": CAS,
        "ids": donnees.identifiants_utilisateurs(),
        "nb_users": sum(x["nb_users"] for x in m), "nb_roles": sum(x["nb_roles"] for x in m),
        "nb_ressources": sum(x["nb_resources"] for x in m)})


@require_GET
def api_reseau(request, tenant):
    reseau = donnees.reseau(tenant)
    if reseau is None:
        raise Http404
    return JsonResponse(reseau)


@require_GET
def api_gold(request):
    reponse = JsonResponse(gold.lire())
    reponse["Cache-Control"] = "no-store"
    return reponse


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
    return render(request, "cluster.html", {"services": services, "nb_ok": sum(etats), "v": _version(),
                                             "dossier": settings.BASE_DIR.parent})
