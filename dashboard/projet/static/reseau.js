// Graphe d'une entreprise : ressources au centre, roles en couronne, utilisateurs autour de leur premier role.
const NS = "http://www.w3.org/2000/svg", zone = document.getElementById("reseau"), choix = document.getElementById("entreprise");
const info = document.getElementById("reseau-info"), L = 1000, H = 740, OR = Math.PI * (3 - Math.sqrt(5));
const s = (nom, attrs, parent, texte) => { const e = document.createElementNS(NS, nom); for (const k in attrs) e.setAttribute(k, attrs[k]); if (texte !== undefined) e.textContent = texte; parent.append(e); return e; };
const spirale = (i, pas, cx, cy) => { const r = pas * Math.sqrt(i + .5); return [cx + r * Math.cos(i * OR), cy + r * Math.sin(i * OR)]; };

function dessiner(d) {
  const svg = document.createElementNS(NS, "svg"), pos = {}, membres = {}, voisins = {};
  svg.setAttribute("viewBox", `0 0 ${L} ${H}`); svg.setAttribute("role", "img");
  svg.setAttribute("aria-label", `Graphe de ${d.tenant} : ${d.utilisateurs.length} utilisateurs, ${d.roles.length} rôles, ${d.ressources.length} ressources.`);
  d.roles.forEach(r => { membres[r.id] = []; });
  const premier = {};
  d.a_role.forEach(([u, r]) => { if (!premier[u] || (d.roles.find(x => x.id === premier[u]).autre)) premier[u] = r; });
  const seuls = d.utilisateurs.filter(u => !premier[u.id]);
  d.utilisateurs.forEach(u => { if (premier[u.id]) membres[premier[u.id]].push(u.id); });
  const rayon = r => 6.3 * Math.sqrt(membres[r.id].length + 6) + 16, tour = d.roles.reduce((t, r) => t + rayon(r), 0);
  let angle = -Math.PI / 2;
  d.roles.forEach(r => {
    const part = Math.PI * 2 * rayon(r) / tour; angle += part / 2;
    const cx = L / 2 + 375 * Math.cos(angle), cy = H / 2 + 262 * Math.sin(angle); angle += part / 2;
    pos[r.id] = [cx, cy];
    membres[r.id].forEach((u, i) => { pos[u] = spirale(i + 5, 6.3, cx, cy); });
  });
  seuls.forEach((u, i) => { pos[u.id] = [20 + i * 9, H - 14]; });
  d.ressources.forEach((r, i) => { pos[r.id] = spirale(i, Math.min(10, 135 / Math.sqrt(d.ressources.length)), L / 2, H / 2); });

  const autre = new Set([...d.roles, ...d.ressources].filter(x => x.autre).map(x => x.id));
  const traits = s("g", { class: "traits" }, svg), points = s("g", {}, svg), lignes = [];
  const lien = ([a, b], type) => {
    const rouge = autre.has(a) || autre.has(b);
    const e = s("line", { x1: pos[a][0], y1: pos[a][1], x2: pos[b][0], y2: pos[b][1], class: rouge ? "rouge" : type }, traits);
    lignes.push([e, a, b]); (voisins[a] ||= new Set()).add(b); (voisins[b] ||= new Set()).add(a);
  };
  d.peut.forEach(l => lien(l, "peut")); d.a_role.forEach(l => lien(l, "a-role"));
  traits.querySelectorAll(".rouge").forEach(e => traits.append(e));              // les liens rouges au-dessus
  const noeud = (id, r, classe, titre) => { const c = s("circle", { cx: pos[id][0], cy: pos[id][1], r, class: classe, "data-id": id }, points); s("title", {}, c, titre); };
  d.ressources.forEach(r => noeud(r.id, 4, r.autre ? "etranger" : "ressource", `${r.id} · ${r.type}, ${r.sensibilite}`));
  d.utilisateurs.forEach(u => noeud(u.id, 3.6, u.actif ? "utilisateur" : "utilisateur inactif", `${u.id}${u.actif ? "" : " (compte désactivé)"} · cliquer pour voir ses droits`));
  d.roles.forEach(r => { noeud(r.id, 12, r.autre ? "etranger" : "role", `${r.id} · ${membres[r.id].length} utilisateurs autour`); s("text", { x: pos[r.id][0], y: pos[r.id][1] - 17, class: "nom" }, points, r.autre ? `${r.nom} (${r.tenant})` : r.nom); });

  svg.addEventListener("pointerover", e => {
    const id = e.target.dataset?.id;
    svg.classList.toggle("focus", !!id);
    svg.querySelectorAll(".vu").forEach(x => x.classList.remove("vu"));
    if (!id) return;
    lignes.forEach(([l, a, b]) => { if (a === id || b === id) l.classList.add("vu"); });
    points.querySelectorAll("circle").forEach(c => { if (c.dataset.id === id || voisins[id]?.has(c.dataset.id)) c.classList.add("vu"); });
  });
  svg.addEventListener("pointerleave", () => svg.classList.remove("focus"));
  svg.addEventListener("click", e => { if (e.target.classList.contains("utilisateur")) location.href = `?t=${d.tenant}&u=${e.target.dataset.id}#utilisateur`; });
  zone.replaceChildren(svg);
  const nb = lignes.filter(([, a, b]) => autre.has(a) || autre.has(b)).length;
  info.textContent = `${d.utilisateurs.length} utilisateurs, ${d.roles.filter(r => !r.autre).length} rôles, ${d.ressources.filter(r => !r.autre).length} ressources, ${lignes.length} liens, dont ${nb} vers une autre entreprise.`;
}
let demande = 0;
async function charger() {
  const moi = ++demande;
  try {
    const rep = await fetch(zone.dataset.url.replace("T-00", choix.value)); if (!rep.ok) throw 0;
    const d = await rep.json(); if (moi === demande) dessiner(d);
  } catch { if (moi === demande) { zone.replaceChildren(); info.textContent = "Le graphe n'a pas pu être chargé. Vérifiez que le serveur Django est lancé."; } }
}
choix.addEventListener("change", () => {            // l'entreprise choisie est gardee au prochain clic
  document.querySelector(".recherche [name=t]").value = choix.value;
  document.querySelectorAll(".choix a").forEach(a => { const u = new URL(a.href); u.searchParams.set("t", choix.value); a.href = u; });
  charger();
});
charger();
