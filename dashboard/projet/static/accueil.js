const boutons = document.querySelectorAll(".chaine button");
boutons.forEach(b => b.addEventListener("click", () => {
  boutons.forEach(x => x.setAttribute("aria-pressed", x === b));
  document.querySelectorAll("[data-t]").forEach(p => { p.hidden = p.dataset.t !== b.dataset.e; });
}));
