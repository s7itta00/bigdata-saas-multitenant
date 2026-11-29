# Données du projet « SaaS multi-tenant » (Big Data 2)

## Contenu

| Fichier | Rôle |
|---|---|
| `producer.py` | Générateur d'événements (modes `file`, `kafka`, `graph`). Python 3.8+, sans dépendance hors mode Kafka (`pip install kafka-python` ou `confluent-kafka`). |
| `tenants.json` | Référentiel statique des 12 entreprises clientes (JSON Lines). |
| `graph/` | Graphe utilisateurs–rôles–ressources pour la Partie 6 (JSON Lines), identique à `python producer.py --mode graph`. |

## Lancement

```bash
# Parties 2 et 3 : historique (7 jours simulés à partir du 09/11/2026)
python producer.py --mode file --n 50000            # -> events_history.jsonl

# Parties 4 et 5 : flux temps réel dans le topic Kafka "events" (3 partitions)
python producer.py --mode kafka --rate 20 --bootstrap localhost:9092
python producer.py --mode kafka --rate 20 --dry-run  # test sans Kafka

# Partie 6 : régénérer le graphe
python producer.py --mode graph --outdir graph
```

La clé des messages Kafka est `tenant_id`. Avec la même graine (`--seed`, 42 par défaut),
les trois modes utilisent les mêmes tenants, utilisateurs, rôles et ressources.

## Référentiel `tenants.json`

`tenant_id`, `name`, `sector`, `plan` (free, starter, pro, enterprise), `city`, `seats`, `created_at`.

## Flux `events` (un événement JSON par action)

```json
{
  "event_id": "EVT-000000123",
  "tenant_id": "T-03",
  "user_id": "U-03-0042",
  "session_id": "SES-00000456",
  "event_type": "RESOURCE_READ",
  "resource_id": "RS-03-0107",
  "endpoint": "/api/documents/[id]",
  "method": "GET",
  "status": "OK",
  "http_status": 200,
  "latency_ms": 134,
  "client": "web",
  "event_time": "2026-11-15T12:34:56Z"
}
```

- `event_type` : LOGIN, LOGOUT, PAGE_VIEW, RESOURCE_READ, RESOURCE_WRITE, RESOURCE_DELETE, EXPORT, API_CALL.
- `status` : OK, ERROR (erreur applicative 4xx/5xx), DENIED (401 connexion refusée, 403 accès non autorisé).
- `resource_id` vaut `null` pour LOGIN, LOGOUT et PAGE_VIEW.
- `client` : web, mobile, api.

Le générateur simule volontairement des cas réels : environ 5 % d'événements en retard
(jusqu'à 15 minutes) et environ 2 % de doublons (même `event_id`). Quelques événements
référencent une ressource absente du référentiel (ressource supprimée).

## Graphe `graph/`

Sommets (colonne `id` + `tenant_id` + `type`) :

| Fichier | `type` | Attributs |
|---|---|---|
| `users.json` | user | `name`, `department`, `is_service_account`, `status` (active, disabled), `created_at` |
| `roles.json` | role | `name` (owner, admin, manager…), `privilege_level` (1 à 4) |
| `resources.json` | resource | `name`, `resource_type` (project, document, dataset, invoice…), `sensitivity` (public, internal, confidential, restricted) |

Arêtes (colonnes `src`, `dst`, `relationship`, `tenant_id`) :

| Fichier | Relation | Attributs |
|---|---|---|
| `has_role.json` | HAS_ROLE (user → role) | `granted_at` |
| `can_access.json` | CAN_ACCESS (role → resource) | `permission` (read, write, admin) |

Les arêtes ACCESSED (user → resource) se construisent à partir des événements du flux
(`user_id`, `resource_id`, nombre d'accès, statut).

Les identifiants sont stables et uniques sur toute la plateforme (`U-03-0042`, `RL-03-ADMIN`,
`RS-03-0107`) ; les *noms* de rôles (« admin », « viewer »…) se répètent d'un tenant à l'autre
et ne doivent pas servir d'identifiant. Pour GraphX, associez à chaque `id` un `VertexId` (Long).

## Correspondance avec l'énoncé (Parties 2 à 5)

| Énoncé (version commandes) | Données SaaS |
|---|---|
| `orders`, `orders_history.jsonl` | topic `events`, `events_history.jsonl` |
| `restaurants.json` (jointure) | `tenants.json` (jointure sur `tenant_id`) |
| commandes DELIVERED | événements `status = OK` |
| CA / panier moyen par ville | nombre d'événements et taux d'erreur (ERROR / total) par tenant ; latence moyenne par tenant |
| top 5 restaurants | top 5 ressources les plus consultées |
| CA par catégorie et ville | activité par `plan` / `sector` et par tenant |
| UDF `distance_band(distance_km)` | UDF `latency_band(latency_ms)` : rapide (< 200 ms), moyen (200 à 1000 ms), lent (> 1000 ms) |
| partitionnement par `city` | partitionnement par `tenant_id` (et `date`) |
| `dropDuplicates(["order_id","status"])` | `dropDuplicates(["event_id"])` |
| taux d'annulation (fenêtre sliding) | taux d'erreur par tenant (fenêtre sliding) |
| session_window par `courier_id` | session_window par `user_id` : durée d'une session d'activité |
| `gold/kpi_city_10min/` | `gold/kpi_tenant_10min/` |
