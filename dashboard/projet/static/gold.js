// Affiche la table Gold et la relit toutes les 15 secondes.
const URL_GOLD = document.getElementById("gold").dataset.url, noms = JSON.parse(document.getElementById("noms").textContent);
const $ = id => document.getElementById(id), n = (v, d = 0) => v.toLocaleString("fr-FR", { useGrouping: "always", minimumFractionDigits: d, maximumFractionDigits: d });
const heure = iso => iso.slice(11, 16), jour = iso => new Date(iso).toLocaleDateString("fr-FR", { timeZone: "UTC", day: "numeric", month: "long", year: "numeric" });
let choisie = null, table = null;

function cellules(valeurs) {
  const tr = document.createElement("tr");
  valeurs.forEach(v => { const td = document.createElement("td"); td.textContent = v; tr.append(td); });
  return tr;
}
function dessinerGold() {
  const fenetres = new Map();
  table.lignes.forEach(l => fenetres.set(l.debut, [...(fenetres.get(l.debut) || []), l]));
  const debuts = [...fenetres.keys()].slice(-12);
  if (!debuts.includes(choisie)) choisie = null;
  const active = choisie || debuts.at(-1), total = d => fenetres.get(d).reduce((s, l) => s + l.evenements, 0), max = Math.max(...debuts.map(total));
  const focus = document.activeElement?.dataset?.debut;
  $("colonnes").replaceChildren(...debuts.map(d => {
    const b = document.createElement("button"), v = document.createElement("span"), i = document.createElement("i"), h = document.createElement("small");
    v.textContent = n(total(d)); i.style.height = `${Math.max(2, 130 * total(d) / max)}px`; h.textContent = heure(d);
    b.dataset.debut = d; b.title = `${jour(d)}, tranche de ${heure(d)} : ${n(total(d))} événements`;
    b.setAttribute("aria-label", b.title); b.setAttribute("aria-pressed", d === active);
    b.append(v, i, h); b.addEventListener("click", () => { choisie = d; dessinerGold(); });
    return b;
  }));
  if (focus) $("colonnes").querySelector(`[data-debut="${focus}"]`)?.focus();
  $("titre-fenetre").textContent = `Détail de la tranche commencée à ${heure(active)} (UTC), le ${jour(active)}`;
  $("lignes").replaceChildren(...[...fenetres.get(active)].sort((a, b) => b.evenements - a.evenements)
    .map(l => cellules([noms[l.tenant] || l.tenant, n(l.evenements), n(l.erreurs), n(l.refus), n(l.latence, 1) + " ms"])));
}
async function actualiser() {
  let r;
  try { const rep = await fetch(URL_GOLD); if (!rep.ok) throw 0; r = await rep.json(); }
  catch { $("etat").className = "etat-gold"; $("etat").textContent = "Le serveur Django ne répond pas."; return; }
  table = r.table;
  $("etat").className = "etat-gold " + r.etat;
  $("etat").textContent = { direct: "En direct : le pipeline écrit en ce moment", connecte: "Table lue dans MinIO, aucune écriture récente", enregistre: "Copie enregistrée" }[r.etat];
  $("gold").hidden = !table?.lignes.length;
  if (!table?.lignes.length) { $("source").textContent = (r.erreur ? r.erreur + " " : "") + "Aucune donnée Gold à afficher : lancez l'étape pipeline."; return; }
  dessinerGold();
  $("source").textContent = `${r.erreur ? r.erreur + " " : ""}Table Delta kpi_tenant_10min, version ${table.version}, écrite par Spark le ${jour(table.maj)} à ${heure(table.maj)} (UTC). ${n(table.lignes.length)} lignes. Cliquez sur une colonne pour voir son détail.`;
}
actualiser();
setInterval(() => { if (!document.hidden) actualiser(); }, 15000);
