"""Lecture des resultats du projet. Aucun calcul Spark ici : on lit les fichiers deja produits."""
import json
from collections import defaultdict
from datetime import datetime
from functools import lru_cache
from pathlib import Path

DASH = Path(__file__).resolve().parent.parent
RACINE = DASH.parent
GRAPHE = RACINE / "data" / "graph"
SORTIES = RACINE / "jobs" / "sorties"

REGLES = {
    "R1": "Trop de rôles (4 ou plus)",
    "R2": "Compte désactivé avec un rôle puissant",
    "R3": "Lien entre deux entreprises",
    "R4": "Lien vers une ressource inexistante",
    "R5": "Ressource sensible trop ouverte",
    "R6": "Accès refusés à répétition",
    "R7": "Exports massifs par un compte de service",
}
ACCENTS = [("compte desactive", "compte désactivé"), ("role", "rôle"), ("accessible a ", "accessible à "),
           ("acces refuses", "accès refusés"), (" acces ", " accès "), ("meme", "même"),
           ("referentiel", "référentiel"), ("supprimee", "supprimée")]
GRAVITES = ["critique", "haute", "moyenne", "basse"]


def _accents(texte):
    for sans, avec in ACCENTS:
        texte = texte.replace(sans, avec)
    return texte


def _json(chemin):
    return json.loads(chemin.read_text(encoding="utf-8"))


def _jsonl(chemin):
    return [json.loads(l) for l in chemin.read_text(encoding="utf-8").splitlines() if l.strip()]


@lru_cache
def tenants():
    return _json(DASH / "donnees" / "tenants.json")


def erreurs_par_offre():
    """Taux d'erreur en % pour chaque offre commerciale."""
    total, erreurs = defaultdict(int), defaultdict(int)
    for t in tenants():
        total[t["plan"]] += t["total"]
        erreurs[t["plan"]] += t["erreurs"]
    return {offre: round(100 * erreurs[offre] / total[offre], 2) for offre in total}


@lru_cache
def metriques_graphe():
    return _json(SORTIES / "graph_metrics_dashboard.json")


@lru_cache
def alertes():
    lignes = [{"tenant": a["tenant_id"], "code": a["regle"][:2], "regle": REGLES[a["regle"][:2]],
               "gravite": a["gravite"], "entite": a["entite"].replace(" -> ", " → "), "motif": _accents(a["motif"])}
              for a in metriques_graphe()["anomalies"]]
    return sorted(lignes, key=lambda a: (GRAVITES.index(a["gravite"]), a["code"], a["tenant"], a["entite"]))


@lru_cache
def _graphe():
    users = {u["id"]: u for u in _jsonl(GRAPHE / "users.json")}
    roles = {r["id"]: r for r in _jsonl(GRAPHE / "roles.json")}
    ressources = {r["id"]: r for r in _jsonl(GRAPHE / "resources.json")}
    roles_de, droits = defaultdict(list), defaultdict(list)
    for a in _jsonl(GRAPHE / "has_role.json"):
        roles_de[a["src"]].append(a["dst"])
    for a in _jsonl(GRAPHE / "can_access.json"):
        if a["dst"] in ressources:                      # les liens orphelins sont exclus, comme en Partie 6
            droits[a["src"]].append((a["dst"], a["permission"]))
    return users, roles, ressources, roles_de, droits


def identifiants_utilisateurs():
    return sorted(_graphe()[0])


def fiche_utilisateur(uid, max_ressources=9):
    """Utilisateur -> roles -> ressources, pour le dessin. Les ressources d'un autre tenant passent en premier."""
    users, roles, ressources, roles_de, droits = _graphe()
    u = users.get(uid)
    if u is None:
        return None
    acces = _json_acces().get(uid, {})
    ses_roles = roles_de[uid]
    atteintes = {r for role in ses_roles for r, _ in droits[role]}
    choisies = sorted(atteintes, key=lambda r: (ressources[r]["tenant_id"] == u["tenant_id"], -acces.get(r, 0), r))[:max_ressources]
    return {
        "utilisateur": {"id": uid, "tenant": u["tenant_id"], "actif": u["status"] == "active",
                        "service": u["is_service_account"], "nb_acces": sum(acces.values())},
        "roles": [{"id": r, "nom": roles[r]["name"], "niveau": roles[r]["privilege_level"],
                   "tenant": roles[r]["tenant_id"], "autre": roles[r]["tenant_id"] != u["tenant_id"]} for r in ses_roles],
        "ressources": [{"id": r, "type": ressources[r]["resource_type"], "sensibilite": ressources[r]["sensitivity"],
                        "tenant": ressources[r]["tenant_id"], "autre": ressources[r]["tenant_id"] != u["tenant_id"],
                        "acces": acces.get(r, 0)} for r in choisies],
        "liens": [[role, r] for role in ses_roles for r, _ in droits[role] if r in choisies],
        "total_ressources": len(atteintes),
        "alertes": [a for a in alertes() if uid in a["entite"].split(" → ")],
    }


def reseau(tid):
    """Graphe d'une entreprise : ses utilisateurs, ses roles, ses ressources et ce qu'ils atteignent ailleurs."""
    users, roles, ressources, roles_de, droits = _graphe()
    siens = [u for u in users.values() if u["tenant_id"] == tid]
    if not siens:
        return None
    a_role = [(u["id"], r) for u in siens for r in roles_de.get(u["id"], [])]
    ids_roles = {r["id"] for r in roles.values() if r["tenant_id"] == tid}
    # d'un role d'une autre entreprise, on montre le role mais pas toutes ses ressources (dessin illisible sinon)
    peut = sorted({(r, x) for r in ids_roles for x, _ in droits.get(r, [])})
    ids_ress = {r["id"] for r in ressources.values() if r["tenant_id"] == tid} | {x for _, x in peut}
    ids_roles |= {r for _, r in a_role}
    return {"tenant": tid, "a_role": a_role, "peut": peut,
            "utilisateurs": [{"id": u["id"], "actif": u["status"] == "active"} for u in siens],
            "roles": [{"id": r, "nom": roles[r]["name"], "tenant": roles[r]["tenant_id"],
                       "autre": roles[r]["tenant_id"] != tid} for r in sorted(ids_roles)],
            "ressources": [{"id": x, "type": ressources[x]["resource_type"], "sensibilite": ressources[x]["sensitivity"],
                            "autre": ressources[x]["tenant_id"] != tid} for x in sorted(ids_ress)]}


def preuve():
    """Ecrite par « partie5_pipeline.py verif ». Pas de cache : relue a chaque affichage."""
    p = _json(SORTIES / "preuve_streaming.json")
    p["date"] = datetime.fromisoformat(p["date"])
    return p


@lru_cache
def _json_acces():
    return _json(DASH / "donnees" / "acces.json")
