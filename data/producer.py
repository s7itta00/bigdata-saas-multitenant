"""
producer.py - Générateur d'événements d'activité d'un SaaS multi-tenant (projet Big Data 2).

Trois modes :

  1) Fichier (historique pour les Parties 2 et 3) :
       python producer.py --mode file --n 50000
     -> écrit events_history.jsonl (un événement JSON par ligne)

  2) Kafka (flux temps réel pour les Parties 4 et 5) :
       python producer.py --mode kafka --rate 20
     -> publie environ 20 événements par seconde dans le topic "events"
        (clé du message = tenant_id, valeur = événement JSON en UTF-8)
        Ajoutez --dry-run pour afficher les événements sans Kafka.

  3) Graphe (Partie 6) :
       python producer.py --mode graph --outdir graph
     -> écrit les sommets (users, roles, resources) et les arêtes
        (has_role, can_access) du graphe utilisateurs-rôles-ressources.
        Les arêtes ACCESSED se déduisent des événements (user_id -> resource_id).

Avec la même graine (--seed), les trois modes partagent exactement les mêmes
tenants, utilisateurs, rôles et ressources.
"""

import argparse
import heapq
import json
import os
import random
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------
# Paramètres de la simulation
# --------------------------------------------------------------------------
PLAN_ACTIVITY = {"enterprise": 1.25, "pro": 1.0, "starter": 0.8, "free": 0.6}
PLAN_ERROR = {"enterprise": 0.006, "pro": 0.010, "starter": 0.016, "free": 0.025}
PLAN_LATENCY = {"enterprise": 0.85, "pro": 1.0, "starter": 1.15, "free": 1.35}

# Rôles possibles : (nom, niveau de privilège)
ROLE_CATALOG = [("owner", 4), ("admin", 4), ("manager", 3), ("developer", 3), ("billing", 3),
                ("auditor", 2), ("support", 2), ("member", 2), ("viewer", 1), ("api-service", 2)]
ROLE_CORE = ["owner", "admin", "manager", "member", "viewer"]

# Types de ressources : (poids, endpoint, sensibilité possible)
RESOURCE_TYPES = {
    "project":   (24, "/api/projects/[id]",   ["internal", "internal", "confidential"]),
    "document":  (28, "/api/documents/[id]",  ["public", "internal", "internal", "confidential"]),
    "dashboard": (12, "/api/dashboards/[id]", ["internal", "internal", "public"]),
    "dataset":   (10, "/api/datasets/[id]",   ["internal", "confidential", "restricted"]),
    "invoice":   (12, "/api/invoices/[id]",   ["confidential", "restricted"]),
    "api_key":   (4,  "/api/keys/[id]",       ["restricted"]),
    "settings":  (3,  "/api/settings/[id]",   ["confidential", "restricted"]),
    "report":    (7,  "/api/reports/[id]",    ["internal", "confidential"]),
}
DEPARTMENTS = ["direction", "finance", "operations", "commercial", "it", "rh", "support", "marketing"]
PAGES = ["/dashboard", "/projects", "/documents", "/reports", "/settings", "/billing", "/team", "/search"]
CLIENTS = ["web", "web", "web", "web", "mobile", "api"]

# Actions dans une session : (type, poids, méthode, permission requise)
ACTIONS = [("PAGE_VIEW", 34, "GET", None), ("RESOURCE_READ", 30, "GET", "read"),
           ("API_CALL", 11, "GET", "read"), ("RESOURCE_WRITE", 16, "PUT", "write"),
           ("EXPORT", 6, "POST", "read"), ("RESOURCE_DELETE", 3, "DELETE", "admin")]
LATENCY_MED = {"LOGIN": 180, "LOGOUT": 40, "PAGE_VIEW": 120, "RESOURCE_READ": 90, "API_CALL": 60,
               "RESOURCE_WRITE": 210, "EXPORT": 900, "RESOURCE_DELETE": 150}
PERM_RANK = {"read": 1, "write": 2, "admin": 3}

P_LOGIN_FAIL = 0.035         # mot de passe erroné avant une connexion réussie
P_OFF_PERMISSION = 0.025     # tentative sur une ressource non autorisée (-> DENIED)
P_FAVORITE = 0.75            # ressource parmi les ressources habituelles de l'utilisateur
P_UNKNOWN_RESOURCE = 0.002   # ressource absente du référentiel (supprimée)
P_LOGOUT = 0.6
MEAN_ACTIONS = 8
P_IDLE = 0.06                # pause longue (6 à 12 min) au sein d'une session
P_LATE = 0.05                # événement en retard
MAX_LATE_S = 15 * 60         # retard maximal : 15 minutes
P_DUP = 0.02                 # doublon (même event_id)

# Volume selon l'heure de event_time (UTC ; heure locale = UTC + 1) et le jour (lundi = 0)
HOURLY = [0.10, 0.06, 0.05, 0.04, 0.04, 0.06, 0.15, 0.45, 1.30, 2.10, 2.30, 2.20,
          1.60, 1.40, 2.00, 2.20, 2.00, 1.60, 1.00, 0.60, 0.45, 0.35, 0.25, 0.15]
DAILY = [1.10, 1.10, 1.05, 1.05, 0.95, 0.35, 0.25]

# Incidents applicatifs (taux d'erreurs élevé sur un tenant)
INCIDENT_EVERY_H = 30        # en moyenne un incident toutes les 30 h simulées
INCIDENT_MIN = (12, 35)


def iso(ts):
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Picker:
    """Tirage pondéré rapide (poids cumulés précalculés)."""

    def __init__(self, items, weights):
        self.items = list(items)
        acc, self.cum = 0.0, []
        for w in weights:
            acc += w
            self.cum.append(acc)

    def pick(self, rng):
        return rng.choices(self.items, cum_weights=self.cum)[0]


# --------------------------------------------------------------------------
# Population : tenants, utilisateurs, rôles, ressources, droits
# --------------------------------------------------------------------------
class Population:
    def __init__(self, tenants, seed):
        rng = random.Random(seed)
        srng = random.Random(f"saas/{seed}")
        self.tenants = {t["tenant_id"]: t for t in tenants}
        self.tids = list(self.tenants)
        self.users, self.roles, self.resources = {}, {}, {}
        self.has_role, self.can_access = [], []
        self.u_by_t, self.r_by_t, self.res_by_t = {}, {}, {}
        self.activity = {}

        for tid in self.tids:
            self._build_tenant(rng, tid)

        # droits effectifs : utilisateur -> {ressource: permission}
        self._rights()

        # ---- comportements particuliers (identifiants tirés depuis la graine) ----
        big = [t for t in self.tids if len(self.u_by_t[t]) >= 100]
        # cumul de rôles
        ta = srng.choice(big)
        self.x_hoarder = srng.choice([u for u in self.u_by_t[ta] if not self.users[u]["is_service_account"]
                                      and self.users[u]["status"] == "active"])
        have = {e["dst"] for e in self.has_role if e["src"] == self.x_hoarder}
        for r in self.r_by_t[ta]:
            if r not in have:
                self._grant(self.x_hoarder, r, "2026-10-%02d" % srng.randint(1, 28))
        # compte désactivé toujours titulaire d'un rôle admin et toujours actif
        tz = srng.choice([t for t in big if t != ta])
        admin_z = f"RL-{tz[2:]}-ADMIN"
        self.x_zombie = srng.choice([u for u in self.u_by_t[tz] if not self.users[u]["is_service_account"]])
        self.users[self.x_zombie]["status"] = "disabled"
        if not any(e["src"] == self.x_zombie and e["dst"] == admin_z for e in self.has_role):
            self._grant(self.x_zombie, admin_z, "2025-02-11")
        # consultant : rôle dans un autre tenant (lien inter-tenant)
        tc, td = srng.sample([t for t in self.tids if t not in (ta,)], 2)
        self.x_consultant = srng.choice([u for u in self.u_by_t[tc] if not self.users[u]["is_service_account"]
                                         and u != self.x_zombie and self.users[u]["status"] == "active"])
        self.x_foreign_role = f"RL-{td[2:]}-MANAGER" if f"RL-{td[2:]}-MANAGER" in self.roles else f"RL-{td[2:]}-MEMBER"
        self._grant(self.x_consultant, self.x_foreign_role, "2026-09-03")
        # rôle mal configuré : accès à des ressources d'un autre tenant
        te, tf = srng.sample([t for t in self.tids if t not in (tc, td)], 2)
        self.x_misrole = f"RL-{te[2:]}-VIEWER"
        self.x_leaked = srng.sample([r for r in self.res_by_t[tf]
                                     if self.resources[r]["sensitivity"] in ("internal", "confidential")], 2)
        for r in self.x_leaked:
            self.can_access.append({"src": self.x_misrole, "dst": r, "relationship": "CAN_ACCESS",
                                    "permission": "read", "tenant_id": te})
        # arêtes orphelines (ressources supprimées)
        for _ in range(3):
            t = srng.choice(self.tids)
            role = srng.choice(self.r_by_t[t])
            self.can_access.append({"src": role, "dst": f"RS-{t[2:]}-9{srng.randint(100, 999)}",
                                    "relationship": "CAN_ACCESS", "permission": "read", "tenant_id": t})
        # compte de service qui exporte la nuit
        tx = srng.choice([t for t in big if t not in (ta, tz)])
        self.x_exfil = next(u for u in self.u_by_t[tx] if self.users[u]["is_service_account"])
        self.x_exfil_targets = [r for r in self.res_by_t[tx]
                                if self.resources[r]["sensitivity"] in ("confidential", "restricted")]
        # force brute sur un compte
        tb = srng.choice(self.tids)
        self.x_brute = srng.choice([u for u in self.u_by_t[tb] if not self.users[u]["is_service_account"]
                                    and self.users[u]["status"] == "active" and u not in
                                    (self.x_hoarder, self.x_consultant)])

        self._rights()
        # les comptes particuliers n'apparaissent dans le flux normal que via leurs scénarios
        self.activity[self.x_exfil] = 0.0
        if self.x_zombie in self.activity:
            self.activity[self.x_zombie] = 0.5

        self.tenant_pick = Picker(self.tids, [sum(self.activity[u] for u in self.u_by_t[t]) for t in self.tids])
        self.user_pick = {t: Picker(self.u_by_t[t], [self.activity[u] for u in self.u_by_t[t]]) for t in self.tids}

    # ---- construction d'un tenant ----------------------------------------
    def _build_tenant(self, rng, tid):
        t = self.tenants[tid]
        code = tid[2:]
        n_users = max(8, int(t["seats"] * rng.uniform(0.82, 0.97)))
        # rôles
        extra = [r for r, _ in ROLE_CATALOG if r not in ROLE_CORE]
        chosen = ROLE_CORE + rng.sample(extra, rng.randint(1, len(extra)))
        if "api-service" not in chosen:
            chosen.append("api-service")
        roles = []
        for name, lvl in ROLE_CATALOG:
            if name in chosen:
                rid = f"RL-{code}-{name.upper().replace('-', '_')}"
                self.roles[rid] = {"id": rid, "tenant_id": tid, "type": "role", "name": name,
                                   "privilege_level": lvl}
                roles.append(rid)
        self.r_by_t[tid] = roles
        # ressources
        n_res = int(30 + n_users * rng.uniform(0.5, 0.8))
        types = list(RESOURCE_TYPES)
        tpick = Picker(types, [RESOURCE_TYPES[k][0] for k in types])
        res = []
        for i in range(1, n_res + 1):
            rt = tpick.pick(rng)
            rsid = f"RS-{code}-{i:04d}"
            self.resources[rsid] = {"id": rsid, "tenant_id": tid, "type": "resource",
                                    "name": f"{rt}-{i:04d}", "resource_type": rt,
                                    "sensitivity": rng.choice(RESOURCE_TYPES[rt][2])}
            res.append(rsid)
        self.res_by_t[tid] = res
        # utilisateurs
        users = []
        n_svc = 1 if n_users < 60 else rng.randint(2, 3)
        created = datetime.strptime(t["created_at"], "%Y-%m-%d")
        span = max(1, (datetime(2026, 11, 1) - created).days)
        for i in range(1, n_users + 1):
            uid = f"U-{code}-{i:04d}"
            svc = i > n_users - n_svc
            self.users[uid] = {
                "id": uid, "tenant_id": tid, "type": "user",
                "name": f"svc-{i:04d}" if svc else f"user-{i:04d}",
                "department": "it" if svc else rng.choice(DEPARTMENTS),
                "is_service_account": svc,
                "status": "disabled" if (not svc and rng.random() < 0.04) else "active",
                "created_at": (created + timedelta(days=rng.randint(0, span))).strftime("%Y-%m-%d")}
            users.append(uid)
        self.u_by_t[tid] = users
        # attribution des rôles
        rset = {self.roles[r]["name"]: r for r in roles}
        humans = [u for u in users if not self.users[u]["is_service_account"]]
        for k, u in enumerate(humans):
            gdate = self.users[u]["created_at"]
            if k == 0 or (k == 1 and len(humans) > 150):
                main = "owner"
            else:
                main = rng.choices(["admin", "manager", "member", "viewer"], [3, 11, 58, 28])[0]
            self._grant(u, rset[main], gdate)
            extras = [n for n in rset if n not in (main, "owner", "api-service")]
            n_extra = rng.choices([0, 1, 2], [72, 23, 5])[0]
            for n in rng.sample(extras, min(n_extra, len(extras))):
                self._grant(u, rset[n], gdate)
        for u in users:
            if self.users[u]["is_service_account"]:
                self._grant(u, rset["api-service"], self.users[u]["created_at"])
        # droits des rôles sur les ressources
        by_type = {}
        for r in res:
            by_type.setdefault(self.resources[r]["resource_type"], []).append(r)
        shared = rng.choice(by_type.get("document", res))  # espace partagé, accessible à tous
        for name, rid in rset.items():
            grants = {}
            if name == "owner":
                grants = {r: "admin" for r in res}
            elif name == "admin":
                grants = {r: "admin" for r in res if self.resources[r]["resource_type"] != "invoice"}
            elif name == "manager":
                grants = {r: "write" for r in res if rng.random() < 0.45
                          and self.resources[r]["resource_type"] not in ("api_key", "settings")}
            elif name == "developer":
                grants = {r: "write" for r in res if self.resources[r]["resource_type"] in
                          ("dataset", "api_key", "dashboard", "project") and rng.random() < 0.7}
            elif name == "billing":
                grants = {r: "write" for r in by_type.get("invoice", [])}
                grants.update({r: "read" for r in by_type.get("report", [])})
            elif name == "auditor":
                grants = {r: "read" for r in res if self.resources[r]["resource_type"] != "api_key"}
            elif name == "support":
                grants = {r: "read" for r in res if self.resources[r]["resource_type"] in
                          ("document", "project") and rng.random() < 0.4}
            elif name == "member":
                grants = {r: rng.choice(["read", "write"]) for r in res if rng.random() < 0.22
                          and self.resources[r]["sensitivity"] in ("public", "internal")}
            elif name == "viewer":
                grants = {r: "read" for r in res if rng.random() < 0.15
                          and self.resources[r]["sensitivity"] in ("public", "internal")}
            elif name == "api-service":
                grants = {r: "read" for r in by_type.get("dataset", []) + by_type.get("report", [])
                          if rng.random() < 0.6}
            grants.setdefault(shared, "read")
            for r, p in grants.items():
                self.can_access.append({"src": rid, "dst": r, "relationship": "CAN_ACCESS",
                                        "permission": p, "tenant_id": tid})
        # activité
        for u in users:
            ud = self.users[u]
            if ud["status"] == "disabled":
                a = 0.0
            elif ud["is_service_account"]:
                a = rng.uniform(1.5, 3.0)
            else:
                a = rng.lognormvariate(0.0, 0.9) * (0.0 if rng.random() < 0.08 else 1.0)  # dormants
            self.activity[u] = a * PLAN_ACTIVITY[t["plan"]]

    def _grant(self, user, role, date):
        self.has_role.append({"src": user, "dst": role, "relationship": "HAS_ROLE",
                              "tenant_id": self.users[user]["tenant_id"], "granted_at": date})

    def _rights(self):
        role_res = {}
        for e in self.can_access:
            role_res.setdefault(e["src"], []).append((e["dst"], e["permission"]))
        self.rights = {}
        for e in self.has_role:
            d = self.rights.setdefault(e["src"], {})
            for r, p in role_res.get(e["dst"], []):
                if r in self.resources and PERM_RANK[p] > PERM_RANK.get(d.get(r), 0):
                    d[r] = p
        self.allowed = {u: sorted(d) for u, d in self.rights.items()}
        rng = random.Random(len(self.users))
        self.favorites = {}
        for u, lst in self.allowed.items():
            own = [r for r in lst if self.resources[r]["tenant_id"] == self.users[u]["tenant_id"]] or lst
            self.favorites[u] = rng.sample(own, min(len(own), rng.randint(3, 8))) if own else []

    # ---- export du graphe -------------------------------------------------
    def write_graph(self, outdir):
        os.makedirs(outdir, exist_ok=True)
        files = {"users.json": list(self.users.values()), "roles.json": list(self.roles.values()),
                 "resources.json": list(self.resources.values()),
                 "has_role.json": self.has_role, "can_access.json": self.can_access}
        for name, rows in files.items():
            with open(os.path.join(outdir, name), "w", encoding="utf-8") as f:
                for row in rows:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
            print(f"  {name:16s} {len(rows):6d} lignes", file=sys.stderr)


# --------------------------------------------------------------------------
# Simulateur (événements discrets)
# --------------------------------------------------------------------------
class Simulator:
    def __init__(self, pop, rng, start_ts, sessions_per_s, use_profile, counter=1):
        self.pop = pop
        self.rng = rng
        self.t = float(start_ts)
        self.rate = sessions_per_s
        self.use_profile = use_profile
        self.lam_max = sessions_per_s * (max(HOURLY) * max(DAILY) if use_profile else 1.0)
        self.ev_no = counter
        self.ses_no = counter // 10
        self.heap = []
        self.seq = 0
        self.stats = Counter()
        self.incident = {}  # tenant -> fin de l'incident
        self._push(self.t + rng.expovariate(self.lam_max), "NEW", None)
        self._push(self._next_night(self.t), "EXFIL", None)
        self._push(self._next_day_slot(self.t, 9, 30), "BRUTE", None)
        # premier incident garanti peu après le début, puis tirage aléatoire
        self._push(self.t + rng.uniform(1800, 4 * 3600) if not use_profile
                   else self._next_day_slot(self.t + 2 * 86400, 10, 0), "INCIDENT", None)

    def _push(self, ts, kind, payload):
        self.seq += 1
        heapq.heappush(self.heap, (ts, self.seq, kind, payload))

    @staticmethod
    def _load(t):
        d = datetime.fromtimestamp(t, tz=timezone.utc)
        return HOURLY[d.hour] * DAILY[d.weekday()]

    def _next_day_slot(self, t, hour, minute):
        d = datetime.fromtimestamp(t, tz=timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        while True:
            cand = (d + timedelta(hours=hour, minutes=minute)).timestamp() + self.rng.uniform(0, 5 * 3600)
            if cand > t:
                return cand
            d += timedelta(days=1)

    def _next_night(self, t):
        d = datetime.fromtimestamp(t, tz=timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        while True:
            cand = (d + timedelta(hours=1, minutes=40)).timestamp() + self.rng.uniform(0, 90 * 60)
            if cand > t:
                return cand
            d += timedelta(days=1)

    # ---- émission ---------------------------------------------------------
    def _event(self, ts, uid, sid, etype, client, resource=None, endpoint=None, method="GET",
               status="OK", http=200, lat_factor=1.0, tenant=None):
        rng, pop = self.rng, self.pop
        tid = tenant or pop.users[uid]["tenant_id"]
        plan = pop.tenants[tid]["plan"]
        lat = LATENCY_MED[etype] * PLAN_LATENCY[plan] * rng.lognormvariate(0.0, 0.55) * lat_factor
        if status == "DENIED":
            lat *= 0.3
        ev = {"event_id": f"EVT-{self.ev_no:09d}", "tenant_id": tid, "user_id": uid, "session_id": sid,
              "event_type": etype, "resource_id": resource, "endpoint": endpoint, "method": method,
              "status": status, "http_status": http, "latency_ms": max(3, int(lat)), "client": client,
              "event_time": iso(ts)}
        self.ev_no += 1
        self.stats["events"] += 1
        arrival = ts
        if rng.random() < P_LATE:
            arrival = ts + rng.uniform(30, MAX_LATE_S)
            self.stats["late"] += 1
        self._push(arrival, "EMIT", ev)
        if rng.random() < P_DUP:
            self._push(arrival + rng.uniform(1, 90), "EMIT", ev)
            self.stats["dup"] += 1

    def _outcome(self, tid, t, etype):
        """Retourne (status, http) pour une action autorisée."""
        rng = self.rng
        p = PLAN_ERROR[self.pop.tenants[tid]["plan"]]
        if etype == "EXPORT":
            p *= 2.5
        inc = self.incident.get(tid, 0) > t
        if inc:
            p = 0.45
        if rng.random() < p:
            if inc or rng.random() < 0.7:
                return "ERROR", rng.choice([500, 500, 502, 503, 504]), (6.0 if inc else 2.5)
            return "ERROR", rng.choice([404, 409, 422]), 1.0
        return "OK", (201 if etype == "RESOURCE_WRITE" and rng.random() < 0.2 else
                      204 if etype == "RESOURCE_DELETE" else 200), (1.8 if inc else 1.0)

    # ---- sessions ---------------------------------------------------------
    def _session(self, t, uid=None, tenant=None):
        rng, pop = self.rng, self.pop
        tid = tenant or pop.tenant_pick.pick(rng)
        uid = uid or pop.user_pick[tid].pick(rng)
        tid = pop.users[uid]["tenant_id"]
        svc = pop.users[uid]["is_service_account"]
        sid = f"SES-{self.ses_no:08d}"
        self.ses_no += 1
        self.stats["sessions"] += 1
        client = "api" if svc else rng.choice(CLIENTS)
        if not svc and rng.random() < P_LOGIN_FAIL:
            for _ in range(rng.choice([1, 1, 1, 2])):
                self._event(t, uid, sid, "LOGIN", client, endpoint="/api/auth/login", method="POST",
                            status="DENIED", http=401)
                t += rng.uniform(5, 40)
        self._event(t, uid, sid, "LOGIN", client, endpoint="/api/auth/login", method="POST")
        n = 1 + int(rng.expovariate(1.0 / MEAN_ACTIONS))
        if svc:
            n = rng.randint(3, 12)
        for _ in range(n):
            gap = rng.lognormvariate(3.0, 0.9)
            if rng.random() < P_IDLE:
                gap = rng.uniform(360, 720)
            t += min(gap, 900)
            self._action(t, uid, sid, client, svc)
        if not svc and rng.random() < P_LOGOUT:
            t += rng.lognormvariate(2.5, 0.8)
            self._event(t, uid, sid, "LOGOUT", client, endpoint="/api/auth/logout", method="POST")

    def _action(self, t, uid, sid, client, svc, forced=None):
        rng, pop = self.rng, self.pop
        tid = pop.users[uid]["tenant_id"]
        if svc:
            etype, method, need = rng.choice([("API_CALL", "GET", "read")] * 4 + [("RESOURCE_READ", "GET", "read")])
        else:
            etype, _, method, need = rng.choices(ACTIONS, [a[1] for a in ACTIONS])[0]
        if forced:
            etype, method, need = forced
        if etype == "PAGE_VIEW":
            st, http, lf = self._outcome(tid, t, etype)
            self._event(t, uid, sid, etype, client, endpoint=rng.choice(PAGES), method="GET",
                        status=st, http=http, lat_factor=lf)
            return
        rights = pop.rights.get(uid, {})
        # choix de la ressource
        off = False
        if rng.random() < P_UNKNOWN_RESOURCE:
            res = f"RS-{tid[2:]}-9{rng.randint(100, 999)}"
        elif rng.random() < P_OFF_PERMISSION or not rights:
            res = rng.choice(pop.res_by_t[tid])
            off = True
        elif rng.random() < P_FAVORITE and pop.favorites.get(uid):
            res = rng.choice(pop.favorites[uid])
        else:
            res = rng.choice(pop.allowed[uid])
        rinfo = pop.resources.get(res)
        endpoint = RESOURCE_TYPES[rinfo["resource_type"]][1] if rinfo else "/api/documents/[id]"
        if etype == "EXPORT":
            endpoint = endpoint.replace("[id]", "[id]/export")
        r_tid = rinfo["tenant_id"] if rinfo else tid
        if rinfo is None:
            self._event(t, uid, sid, etype, client, res, endpoint, method, "ERROR", 404)
            return
        have = rights.get(res)
        if not off and not forced and have and PERM_RANK[have] < PERM_RANK[need] and rng.random() < 0.9:
            # l'interface ne propose que les actions permises : l'utilisateur se contente de lire
            etype, method, need = "RESOURCE_READ", "GET", "read"
            endpoint = RESOURCE_TYPES[rinfo["resource_type"]][1]
        if have is None or PERM_RANK[have] < PERM_RANK[need]:
            self._event(t, uid, sid, etype, client, res, endpoint, method, "DENIED", 403)
            return
        st, http, lf = self._outcome(r_tid, t, etype)
        self._event(t, uid, sid, etype, client, res, endpoint, method, st, http, lf)

    # ---- comportements particuliers --------------------------------------
    def _exfil(self, t):
        rng, pop = self.rng, self.pop
        uid = pop.x_exfil
        sid = f"SES-{self.ses_no:08d}"
        self.ses_no += 1
        self._event(t, uid, sid, "LOGIN", "api", endpoint="/api/auth/token", method="POST")
        for _ in range(rng.randint(25, 60)):
            t += rng.uniform(4, 25)
            res = rng.choice(pop.x_exfil_targets)
            ep = RESOURCE_TYPES[pop.resources[res]["resource_type"]][1].replace("[id]", "[id]/export")
            ok = res in pop.rights.get(uid, {})
            self._event(t, uid, sid, "EXPORT", "api", res, ep, "POST",
                        "OK" if ok else "DENIED", 200 if ok else 403, lat_factor=2.0)
        self._push(self._next_night(t + 3 * 3600), "EXFIL", None)

    def _brute(self, t):
        rng, pop = self.rng, self.pop
        uid = pop.x_brute
        sid = f"SES-{self.ses_no:08d}"
        self.ses_no += 1
        for _ in range(rng.randint(25, 45)):
            t += rng.uniform(1, 6)
            self._event(t, uid, sid, "LOGIN", "web", endpoint="/api/auth/login", method="POST",
                        status="DENIED", http=401)
        self._push(self._next_day_slot(t + 6 * 3600, 9, 30), "BRUTE", None)

    def _start_incident(self, t):
        rng, pop = self.rng, self.pop
        tid = rng.choice(pop.tids[:11])  # jamais le tenant gratuit
        self.incident[tid] = t + rng.uniform(*INCIDENT_MIN) * 60
        self.stats["incidents"] += 1
        self._push(t + rng.expovariate(1.0 / (INCIDENT_EVERY_H * 3600)) + 2 * 3600, "INCIDENT", None)

    def _special(self, t):
        """Activité des comptes particuliers (cumul de rôles, consultant, compte désactivé)."""
        rng, pop = self.rng, self.pop
        r = rng.random()
        if r < 0.40:
            uid = pop.x_hoarder
            self._session(t, uid=uid)
        elif r < 0.75:
            uid = pop.x_consultant
            sid = f"SES-{self.ses_no:08d}"
            self.ses_no += 1
            self._event(t, uid, sid, "LOGIN", "web", endpoint="/api/auth/login", method="POST")
            foreign = [x for x in pop.allowed.get(uid, [])
                       if pop.resources[x]["tenant_id"] != pop.users[uid]["tenant_id"]]
            for _ in range(rng.randint(3, 10)):
                t += rng.lognormvariate(3.0, 0.8)
                if foreign and rng.random() < 0.6:
                    res = rng.choice(foreign)
                    rt = pop.resources[res]["resource_type"]
                    et = rng.choice(["RESOURCE_READ", "RESOURCE_READ", "RESOURCE_WRITE", "EXPORT"])
                    ep = RESOURCE_TYPES[rt][1] + ("/export" if et == "EXPORT" else "")
                    m = {"RESOURCE_READ": "GET", "RESOURCE_WRITE": "PUT", "EXPORT": "POST"}[et]
                    st, http, lf = self._outcome(pop.users[uid]["tenant_id"], t, et)
                    self._event(t, uid, sid, et, "web", res, ep, m, st, http, lf)
                else:
                    self._action(t, uid, sid, "web", False)
        else:
            self._session(t, uid=pop.x_zombie)

    # ---- boucle principale ----------------------------------------------
    def events(self):
        """Génère indéfiniment des couples (instant_d_arrivée, événement), dans l'ordre d'arrivée."""
        rng = self.rng
        while True:
            ts, _, kind, payload = heapq.heappop(self.heap)
            self.t = ts
            if kind == "EMIT":
                yield ts, payload
            elif kind == "NEW":
                load = self._load(ts) if self.use_profile else 1.0
                if not self.use_profile or rng.random() < self.rate * load / self.lam_max:
                    if rng.random() < 0.006 * (1.0 if load > 0.5 else 0.2):
                        self._special(ts)
                    else:
                        self._session(ts)
                self._push(ts + rng.expovariate(self.lam_max), "NEW", None)
            elif kind == "EXFIL":
                self._exfil(ts)
            elif kind == "BRUTE":
                self._brute(ts)
            elif kind == "INCIDENT":
                self._start_incident(ts)


# Nombre moyen d'événements émis par session (sert à caler le débit)
EVENTS_PER_SESSION = 10.3


def load_jsonl(path):
    with open(path, encoding="utf-8") as f:
        txt = f.read().strip()
    if txt.startswith("["):
        return json.loads(txt)
    return [json.loads(line) for line in txt.splitlines() if line.strip()]


# --------------------------------------------------------------------------
# Modes
# --------------------------------------------------------------------------
def run_graph(args, tenants):
    pop = Population(tenants, args.seed)
    print(f"Graphe écrit dans {args.outdir}/ :", file=sys.stderr)
    pop.write_graph(args.outdir)


def run_file(args, tenants):
    start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
    pop = Population(tenants, args.seed)
    rng = random.Random(args.seed + 1)
    avg_profile = sum(HOURLY) / 24 * sum(DAILY) / 7
    rate = args.n / EVENTS_PER_SESSION / (args.days * 86400 * avg_profile)
    sim = Simulator(pop, rng, start, rate, use_profile=True)
    status, etype = Counter(), Counter()
    first = last = None
    with open(args.output, "w", encoding="utf-8") as f:
        for i, (arrival, ev) in enumerate(sim.events()):
            if i >= args.n:
                break
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            status[ev["status"]] += 1
            etype[ev["event_type"]] += 1
            first = first or ev["event_time"]
            last = ev["event_time"]
    print(f"{args.n} événements écrits dans {args.output}", file=sys.stderr)
    print(f"  période couverte : {first} -> {last}", file=sys.stderr)
    print(f"  statuts : {dict(status)}", file=sys.stderr)
    print(f"  types : {dict(etype)}", file=sys.stderr)
    print(f"  sessions : {sim.stats['sessions']}  (en retard : {sim.stats['late']}, doublons : {sim.stats['dup']})",
          file=sys.stderr)


class KafkaSink:
    def __init__(self, bootstrap, topic):
        self.topic = topic
        try:
            from kafka import KafkaProducer  # kafka-python
            self.kind = "kafka-python"
            try:
                self.p = KafkaProducer(bootstrap_servers=bootstrap.split(","), acks="all", linger_ms=20)
            except Exception as exc:  # NoBrokersAvailable, etc.
                sys.exit(f"Erreur : impossible de joindre Kafka sur {bootstrap} ({exc}). "
                         "Vérifiez --bootstrap (localhost:9092 depuis la machine hôte, "
                         "kafka:9092 depuis un conteneur du même réseau Docker).")
        except ImportError:
            try:
                from confluent_kafka import Producer  # confluent-kafka
            except ImportError:
                sys.exit("Erreur : installez kafka-python (pip install kafka-python) "
                         "ou confluent-kafka, ou utilisez --dry-run.")
            self.kind = "confluent-kafka"
            self.p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 20})

    def send(self, key, value):
        if self.kind == "kafka-python":
            self.p.send(self.topic, key=key.encode("utf-8"), value=value.encode("utf-8"))
        else:
            while True:
                try:
                    self.p.produce(self.topic, key=key.encode("utf-8"), value=value.encode("utf-8"))
                    break
                except BufferError:
                    self.p.poll(0.5)
            self.p.poll(0)

    def close(self):
        self.p.flush()
        if self.kind == "kafka-python":
            self.p.close()


class StdoutSink:
    def send(self, key, value):
        sys.stdout.write(value + "\n")
        sys.stdout.flush()

    def close(self):
        pass


def run_kafka(args, tenants):
    sink = StdoutSink() if args.dry_run else KafkaSink(args.bootstrap, args.topic)
    t0_wall = time.time()
    t0_sim = t0_wall
    pop = Population(tenants, args.seed)
    rng = random.Random(args.seed + 1)
    rate = args.rate / EVENTS_PER_SESSION / args.speed
    # event_id dérivés de l'heure de lancement : deux lancements successifs ne réutilisent pas les mêmes
    counter = int(t0_wall - 1_700_000_000) * 100
    # Préchauffage : la simulation démarre une heure plus tôt ; les événements antérieurs au
    # lancement ne sont pas envoyés. Le flux démarre ainsi « en régime établi ».
    warmup = 3600.0
    sim = Simulator(pop, rng, t0_sim - warmup, rate, use_profile=False, counter=counter)
    target = "stdout (dry-run)" if args.dry_run else f"{args.bootstrap} / topic {args.topic}"
    print(f"Envoi vers {target} : ~{args.rate} événements/s (Ctrl+C pour arrêter)", file=sys.stderr)

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.__setitem__("flag", True))
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("flag", True))

    sent = 0
    status = Counter()
    last_log, last_sent = time.time(), 0
    for arrival, ev in sim.events():
        if stop["flag"]:
            break
        if arrival < t0_sim:  # préchauffage
            continue
        wall_due = t0_wall + (arrival - t0_sim) / args.speed
        delay = wall_due - time.time()
        while delay > 0 and not stop["flag"]:
            time.sleep(min(delay, 0.5))
            delay = wall_due - time.time()
        if stop["flag"]:
            break
        sink.send(ev["tenant_id"], json.dumps(ev, ensure_ascii=False))
        sent += 1
        status[ev["status"]] += 1
        now = time.time()
        if now - last_log >= 10:
            print(f"[{iso(now)}] {sent} événements envoyés ({(sent - last_sent) / (now - last_log):.1f}/s)",
                  file=sys.stderr)
            last_log, last_sent = now, sent
        if args.max_events and sent >= args.max_events:
            break
        if args.duration and now - t0_wall >= args.duration:
            break
    sink.close()
    elapsed = max(time.time() - t0_wall, 1e-9)
    print(f"Terminé : {sent} événements en {elapsed:.0f} s ({sent / elapsed:.1f}/s), statuts : {dict(status)}",
          file=sys.stderr)


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description="Générateur d'événements SaaS multi-tenant")
    ap.add_argument("--mode", choices=["file", "kafka", "graph"], required=True)
    ap.add_argument("--tenants", default=os.path.join(here, "tenants.json"),
                    help="référentiel des tenants (défaut : tenants.json à côté du script)")
    ap.add_argument("--seed", type=int, default=42, help="graine aléatoire (défaut : 42)")
    g = ap.add_argument_group("mode file")
    g.add_argument("--n", type=int, default=50000, help="nombre d'événements (défaut : 50000)")
    g.add_argument("--output", default="events_history.jsonl", help="fichier de sortie")
    g.add_argument("--start", default="2026-11-09", help="premier jour simulé, AAAA-MM-JJ (défaut : 2026-11-09)")
    g.add_argument("--days", type=float, default=7, help="nombre de jours simulés (défaut : 7)")
    g = ap.add_argument_group("mode kafka")
    g.add_argument("--rate", type=float, default=20, help="événements par seconde (défaut : 20)")
    g.add_argument("--bootstrap", default="localhost:9092",
                   help="serveur(s) Kafka (défaut : localhost:9092 ; kafka:9092 depuis un conteneur)")
    g.add_argument("--topic", default="events", help="topic Kafka (défaut : events)")
    g.add_argument("--speed", type=float, default=1.0,
                   help="accélération du temps simulé (défaut : 1 = temps réel)")
    g.add_argument("--max-events", type=int, default=0, help="arrêt après N événements (0 = sans fin)")
    g.add_argument("--duration", type=float, default=0, help="arrêt après N secondes (0 = sans fin)")
    g.add_argument("--dry-run", action="store_true", help="affiche les événements au lieu de les envoyer")
    g = ap.add_argument_group("mode graph")
    g.add_argument("--outdir", default="graph", help="dossier de sortie du graphe (défaut : graph)")
    args = ap.parse_args()

    tenants = load_jsonl(args.tenants)
    if args.mode == "file":
        run_file(args, tenants)
    elif args.mode == "graph":
        run_graph(args, tenants)
    else:
        run_kafka(args, tenants)


if __name__ == "__main__":
    main()
