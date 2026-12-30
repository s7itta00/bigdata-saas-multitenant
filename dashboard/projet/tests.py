import socket
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from django.test import SimpleTestCase

from . import donnees, gold


class PagesTest(SimpleTestCase):
    def test_toutes_les_pages_repondent(self):
        for url in ("/", "/cluster/"):
            with self.subTest(url=url):
                self.assertEqual(self.client.get(url).status_code, 200)

    def test_utilisateur_inconnu(self):
        r = self.client.get("/", {"u": "<script>x"})
        self.assertContains(r, "existe pas")
        self.assertNotContains(r, "<SCRIPT>X")

    def test_chiffres_du_tableau_de_bord(self):
        c = self.client.get("/").context
        self.assertEqual((c["total"], c["taux_ok"], len(c["alertes"])), (50000, 95.7, 146))
        self.assertEqual(dict(c["gravites"])["critique"], 36)
        self.assertEqual(sum(int(r["texte"]) for r in c["regles"]), 146)
        self.assertEqual(donnees.erreurs_par_offre(), {"enterprise": 0.74, "pro": 0.86, "starter": 1.92, "free": 2.71})

    def test_reseau(self):
        r = self.client.get("/api/reseau/T-01/").json()
        self.assertEqual((len(r["utilisateurs"]), sum(not x["autre"] for x in r["roles"])), (293, 7))
        connus = {x["id"] for k in ("utilisateurs", "roles", "ressources") for x in r[k]}
        self.assertTrue(all(a in connus and b in connus for a, b in r["a_role"] + r["peut"]))
        self.assertIn("RL-08-MANAGER", [x["id"] for x in r["roles"] if x["autre"]])
        self.assertEqual(self.client.get("/api/reseau/T-99/").status_code, 404)

    def test_port_ouvert_sans_page_web(self):
        """Cas du port 4040 publie par Docker sans application Spark : connexion acceptee, aucune reponse."""
        from .views import _ouvert
        with socket.create_server(("127.0.0.1", 0)) as srv:
            port = srv.getsockname()[1]
            def fermer():
                for _ in range(2):
                    srv.accept()[0].close()
            t = threading.Thread(target=fermer, daemon=True)
            t.start()
            self.assertFalse(_ouvert(port, web=True))
            self.assertTrue(_ouvert(port, web=False))
            t.join(3)


class DonneesTest(SimpleTestCase):
    """Les chiffres affiches doivent etre ceux du rapport."""

    def test_batch(self):
        t = {x["id"]: x for x in donnees.tenants()}
        self.assertEqual(sum(x["total"] for x in t.values()), 50000)
        self.assertEqual(sum(x["ok"] for x in t.values()), 47843)
        self.assertEqual((t["T-01"]["total"], t["T-01"]["taux_erreur"], t["T-01"]["latence"]), (11121, 0.61, 144.6))

    def test_preuve_streaming(self):
        p = donnees.preuve()
        self.assertEqual(p["messages"] - p["doublons_kafka"] - p["absents"], p["silver"] - p["doublons_silver"])

    def test_cas_du_graphe(self):
        consultant = donnees.fiche_utilisateur("U-01-0072")
        self.assertEqual([r["id"] for r in consultant["roles"] if r["autre"]], ["RL-08-MANAGER"])
        self.assertEqual(len(donnees.fiche_utilisateur("U-07-0117")["roles"]), 10)
        self.assertEqual(donnees.fiche_utilisateur("U-04-0129")["utilisateur"]["nb_acces"], 39)
        self.assertFalse(donnees.fiche_utilisateur("U-04-0129")["utilisateur"]["actif"])

    def test_accents_des_motifs(self):
        motifs = " ".join(a["motif"] for a in donnees.alertes())
        self.assertIn("accessible à 100 %", motifs)
        self.assertIn("39 accès dans", motifs)
        self.assertNotIn("accèss", motifs)


class GoldTest(SimpleTestCase):
    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        for m in (mock.patch.object(gold, "COPIE_LOCALE", Path(dossier.name) / "local" / "gold.json"),
                  mock.patch.dict(gold._cache, {"quand": 0.0, "valeur": None})):
            m.start()
            self.addCleanup(m.stop)

    def table(self, minutes):
        return {"version": 7, "maj": gold._iso(datetime.now(timezone.utc) - timedelta(minutes=minutes)), "lu": "", "lignes": []}

    def etat(self, **effet):
        gold._cache["valeur"] = None
        with mock.patch.object(gold, "_lire_minio", **effet):
            return self.client.get("/api/gold/").json()

    def test_direct_seulement_si_ecriture_recente(self):
        self.assertEqual(self.etat(return_value=self.table(1))["etat"], "direct")
        self.assertEqual(self.etat(return_value=self.table(10))["etat"], "connecte")

    def test_minio_eteint_montre_la_copie_du_depot(self):
        r = self.etat(side_effect=ConnectionRefusedError())
        self.assertEqual((r["etat"], r["erreur"]), ("enregistre", "MinIO est arrêté."))
        self.assertEqual((r["table"]["version"], len(r["table"]["lignes"])), (5, 38))

    def test_la_derniere_lecture_sert_de_copie(self):
        self.etat(return_value=self.table(1))
        self.assertEqual(self.etat(side_effect=ConnectionRefusedError())["table"]["version"], 7)
