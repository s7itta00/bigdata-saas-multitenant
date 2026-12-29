const curseur = document.getElementById("retard"), verdict = document.getElementById("verdict");
function maj() {
  const v = Number(curseur.value), texte = v.toLocaleString("fr-FR") + " min";
  document.getElementById("valeur").textContent = texte;
  curseur.setAttribute("aria-valuetext", texte);
  const accepte = v <= 10;
  verdict.classList.toggle("non", !accepte);
  verdict.textContent = accepte
    ? "✓ Accepté : l'événement arrive avant la limite, il entre dans Silver."
    : "✕ Écarté : l'événement arrive après la limite, il n'entre pas dans Silver.";
}
curseur.addEventListener("input", maj);
maj();
