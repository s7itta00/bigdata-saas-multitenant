const d = JSON.parse(document.getElementById("donnees-graphe").textContent);
const NS = "http://www.w3.org/2000/svg", GRIS = "#8b9a91", ROUGE = "#b3261e";
const pas = 58, n = Math.max(d.roles.length, d.ressources.length, 1), H = n * pas + 56;
const svg = document.createElementNS(NS, "svg");
svg.setAttribute("viewBox", `0 0 1000 ${H}`); svg.setAttribute("role", "img");
svg.setAttribute("aria-label", `${d.utilisateur.id} a ${d.roles.length} rôle(s) et peut atteindre ${d.total_ressources} ressource(s).`);
const s = (nom, attrs, parent = svg, texte) => { const e = document.createElementNS(NS, nom); for (const k in attrs) e.setAttribute(k, attrs[k]); if (texte !== undefined) e.textContent = texte; parent.append(e); return e; };
const yDe = (i, total) => 48 + ((n - total) / 2 + i + .5) * pas;
const lien = (x1, y1, x2, y2, rouge) => s("path", { d: `M${x1} ${y1}C${(x1 + x2) / 2} ${y1} ${(x1 + x2) / 2} ${y2} ${x2} ${y2}`, fill: "none", stroke: rouge ? ROUGE : GRIS, "stroke-width": rouge ? 3 : 1.5 });
function carte(x, y, l, titre, sous, couleur, rouge) {
  s("rect", { x, y: y - 23, width: l, height: 46, rx: 6, fill: "#fff", stroke: rouge ? ROUGE : couleur, "stroke-width": rouge ? 3 : 2 });
  s("text", { x: x + 12, y: y - 3, "font-size": 15, "font-weight": 600, fill: "#17231c" }, svg, titre);
  s("text", { x: x + 12, y: y + 15, "font-size": 12.5, fill: rouge ? ROUGE : "#56645c" }, svg, sous);
}
[["Utilisateur", 20], ["Rôles", 370], ["Ressources", 700]].forEach(([t, x]) => s("text", { x, y: 26, "font-size": 15, "font-weight": 600, fill: "#56645c" }, svg, t));
const yU = yDe(0, 1), yRole = {}, yRes = {};
d.roles.forEach((r, i) => { yRole[r.id] = yDe(i, d.roles.length); });
d.ressources.forEach((r, i) => { yRes[r.id] = yDe(i, d.ressources.length); });
const autre = Object.fromEntries(d.roles.map(r => [r.id, r.autre])), resAutre = Object.fromEntries(d.ressources.map(r => [r.id, r.autre]));
const liens = [...d.roles.map(r => [200, yU, 370, yRole[r.id], r.autre]), ...d.liens.map(([r, x]) => [600, yRole[r], 700, yRes[x], autre[r] || resAutre[x]])];
liens.sort((a, b) => a[4] - b[4]).forEach(l => lien(...l));            // les liens rouges passent au-dessus
carte(20, yU, 180, d.utilisateur.id, d.utilisateur.tenant, "#257de0", false);
d.roles.forEach(r => carte(370, yRole[r.id], 230, r.nom, `${r.tenant} · niveau ${r.niveau} sur 4`, "#14693a", r.autre));
d.ressources.forEach(r => carte(700, yRes[r.id], 280, r.id, `${r.type}, ${r.sensibilite} · ${r.acces ? r.acces + " accès" : "jamais ouvert"}`, "#b8641c", r.autre));
document.getElementById("dessin").append(svg);
