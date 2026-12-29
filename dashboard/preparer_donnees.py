"""Resume l'historique (data/events_history.jsonl) en petits fichiers JSON lus par l'interface.

A relancer seulement si les donnees changent :  python dashboard/preparer_donnees.py
Meme calcul que la Partie 2 : total, taux d'erreur et latence moyenne par tenant (doublons compris).
Les acces par utilisateur sont comptes sans les doublons, comme les aretes ACCESSED de la Partie 6.
"""
import json
from collections import Counter, defaultdict
from pathlib import Path

ICI = Path(__file__).resolve().parent
DATA = ICI.parent / "data"

stats = defaultdict(lambda: {"total": 0, "ok": 0, "erreurs": 0, "refus": 0, "latence": 0})
acces, vus = Counter(), set()
with open(DATA / "events_history.jsonl", encoding="utf-8") as f:
    for ligne in f:
        e = json.loads(ligne)
        s = stats[e["tenant_id"]]
        s["total"] += 1
        s["latence"] += e["latency_ms"]
        s[{"OK": "ok", "ERROR": "erreurs", "DENIED": "refus"}[e["status"]]] += 1
        if e["event_id"] not in vus:
            vus.add(e["event_id"])
            if e["resource_id"]:
                acces[(e["user_id"], e["resource_id"])] += 1

sortie = []
with open(DATA / "tenants.json", encoding="utf-8") as f:
    for t in map(json.loads, f):
        s = stats[t["tenant_id"]]
        sortie.append({"id": t["tenant_id"], "nom": t["name"], "secteur": t["sector"], "plan": t["plan"],
                       "ville": t["city"], "total": s["total"], "ok": s["ok"], "erreurs": s["erreurs"],
                       "refus": s["refus"], "taux_erreur": round(100 * s["erreurs"] / s["total"], 2),
                       "latence": round(s["latence"] / s["total"], 1)})

par_user = defaultdict(dict)
for (u, r), n in sorted(acces.items()):
    par_user[u][r] = n
(ICI / "donnees").mkdir(exist_ok=True)
for nom, contenu in (("tenants.json", sortie), ("acces.json", par_user)):
    (ICI / "donnees" / nom).write_text(json.dumps(contenu, ensure_ascii=False), encoding="utf-8")
print(sum(t["total"] for t in sortie), "evenements,", len(vus), "sans doublon,", len(acces), "couples utilisateur-ressource")
