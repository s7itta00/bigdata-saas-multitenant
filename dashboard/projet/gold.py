"""Lecture de la vraie table Gold (Delta Lake dans MinIO), sans Spark.

MinIO allume  -> on lit la table et on garde une copie locale.
MinIO eteint  -> on montre la derniere copie, en le disant clairement.
"""
import json
import os
import socket
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

DASH = Path(__file__).resolve().parent.parent
COPIE_LOCALE = DASH / "donnees" / "local" / "gold.json"       # mise a jour a chaque lecture (hors Git)
COPIE_DEPOT = DASH / "donnees" / "gold.json"                  # copie fournie avec le projet
TABLE = "s3://lake/gold/kpi_tenant_10min"
HOTE, PORT = "127.0.0.1", 9000
OPTIONS = {"AWS_ENDPOINT_URL": f"http://{HOTE}:{PORT}", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
           "AWS_ACCESS_KEY_ID": os.environ.get("MINIO_ROOT_USER", "minioadmin"),
           "AWS_SECRET_ACCESS_KEY": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
           "timeout": "5s", "max_retries": "1"}
RECENT = 180          # le pipeline ecrit chaque minute : au-dela de 3 min, on ne parle plus de direct
_verrou, _cache = threading.Lock(), {"quand": 0.0, "valeur": None}


def _iso(d):
    return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _lire_minio():
    with socket.create_connection((HOTE, PORT), timeout=1):    # echec rapide si MinIO est eteint
        pass
    from deltalake import DeltaTable
    table = DeltaTable(TABLE, storage_options=OPTIONS)
    derniere = next(iter(table.history(1)))
    lignes = table.to_pyarrow_table(engine="datafusion").to_pylist()
    return {"version": table.version(),
            "maj": _iso(datetime.fromtimestamp(derniere["timestamp"] / 1000, timezone.utc)),
            "lu": _iso(datetime.now(timezone.utc)),
            "lignes": sorted(({"debut": _iso(l["fenetre_debut"]), "tenant": l["tenant_id"], "evenements": l["nb_evenements"],
                               "erreurs": l["nb_erreurs"], "refus": l["nb_refus"], "latence": l["latence_moy_ms"]}
                              for l in lignes), key=lambda l: (l["debut"], l["tenant"]))}


def _copie():
    for f in (COPIE_LOCALE, COPIE_DEPOT):
        try:
            return json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return None


def lire():
    """Renvoie la table et son etat : direct (pipeline actif), connecte (MinIO seul) ou enregistre (hors ligne)."""
    with _verrou:                                  # plusieurs onglets ouverts = une seule lecture
        if _cache["valeur"] and time.monotonic() - _cache["quand"] < 5:
            return _cache["valeur"]
        erreur = None
        try:
            table = _lire_minio()
            try:
                COPIE_LOCALE.parent.mkdir(parents=True, exist_ok=True)
                COPIE_LOCALE.write_text(json.dumps(table), encoding="utf-8")
            except OSError:
                pass                               # la copie est un confort, pas une obligation
        except ImportError:
            table, erreur = None, "La bibliothèque deltalake n'est pas installée."
        except OSError:
            table, erreur = None, "MinIO est arrêté."
        except Exception as e:                     # table absente, illisible...
            table, erreur = None, f"La table Gold n'a pas pu être lue ({type(e).__name__})."
        if table is None:
            valeur = {"etat": "enregistre", "erreur": erreur, "table": _copie()}
        else:
            age = datetime.now(timezone.utc) - datetime.fromisoformat(table["maj"])
            valeur = {"etat": "direct" if age.total_seconds() <= RECENT else "connecte", "erreur": None, "table": table}
        _cache.update(quand=time.monotonic(), valeur=valeur)
        return valeur
