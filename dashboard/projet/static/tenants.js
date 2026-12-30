const tenants = JSON.parse(document.getElementById("donnees-tenants").textContent);
const nb = (v, d = 0) => v.toLocaleString("fr-FR", { useGrouping: "always", minimumFractionDigits: d, maximumFractionDigits: d });
const MESURES = {
  total: { titre: "Nombre d'événements", f: v => nb(v), lecture: "Les plus grands clients produisent le plus d'événements." },
  taux_erreur: { titre: "Part des événements en erreur", f: v => nb(v, 2) + " %", lecture: "Plus la barre est longue, plus l'entreprise rencontre d'erreurs. Les accès refusés ne sont pas comptés comme des erreurs." },
  latence: { titre: "Temps de réponse moyen", f: v => nb(v, 1) + " ms", lecture: "Plus la barre est courte, plus le logiciel répond vite." },
};
let mesure = "total", choisi = tenants[0].id;
const el = (balise, texte, classe) => { const e = document.createElement(balise); if (texte !== undefined) e.textContent = texte; if (classe) e.className = classe; return e; };

function dessiner() {
  const m = MESURES[mesure], max = Math.max(...tenants.map(t => t[mesure]));
  document.getElementById("titre-graphique").textContent = m.titre;
  document.getElementById("lecture").textContent = m.lecture;
  const zone = document.getElementById("barres"); zone.replaceChildren();
  [...tenants].sort((a, b) => b[mesure] - a[mesure]).forEach(t => {
    const b = el("button"), piste = el("span", undefined, "piste"), barre = el("i");
    b.setAttribute("aria-pressed", t.id === choisi);
    b.title = `${t.nom} : ${m.f(t[mesure])}`;
    barre.style.width = `calc((100% - 78px) * ${t[mesure] / max})`;
    piste.append(barre, el("span", m.f(t[mesure])));
    b.append(el("span", t.nom), piste);
    b.addEventListener("click", () => { choisi = t.id; dessiner(); document.querySelector('#barres [aria-pressed="true"]').focus(); });
    zone.append(b);
  });
  const t = tenants.find(x => x.id === choisi), fiche = document.getElementById("fiche"), dl = el("dl");
  [["Identifiant", t.id], ["Secteur", t.secteur], ["Ville", t.ville], ["Offre", t.plan], ["Événements", nb(t.total)], ["Réussis", nb(t.ok)],
   ["Erreurs", nb(t.erreurs)], ["Refusés", nb(t.refus)], ["Taux d'erreur", nb(t.taux_erreur, 2) + " %"], ["Temps moyen", nb(t.latence, 1) + " ms"]]
    .forEach(([k, v]) => dl.append(el("dt", k), el("dd", v)));
  fiche.replaceChildren(el("h3", t.nom), dl);
}
document.querySelectorAll(".onglets button").forEach(b => b.addEventListener("click", () => {
  mesure = b.dataset.m;
  document.querySelectorAll(".onglets button").forEach(x => x.setAttribute("aria-pressed", x === b));
  dessiner();
}));
dessiner();
