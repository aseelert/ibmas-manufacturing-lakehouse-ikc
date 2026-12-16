/* Troubleshooting filter (kit file). Every symptom on the page is a level-2 heading with the classes and component from
   attr_list:   ## The port is already in use { .ts data-component="docker" }
   The script adds a search box and one chip per component above the first symptom and hides what does not match. */
(function () {
  function init() {
    var heads = [].slice.call(document.querySelectorAll(".md-typeset h2.ts"));
    if (!heads.length || document.querySelector(".ts-filter")) return;
    var sections = heads.map(function (h) {
      var els = [h], n = h.nextElementSibling;
      while (n && !/^H[12]$/.test(n.tagName)) { els.push(n); n = n.nextElementSibling; }
      return {els: els, comp: (h.dataset.component || "general").toLowerCase(), text: els.map(function (e) { return e.textContent; }).join(" ").toLowerCase()};
    });
    var comps = []; sections.forEach(function (s) { if (comps.indexOf(s.comp) < 0) comps.push(s.comp); });
    var box = document.createElement("div"); box.className = "ts-filter";
    box.innerHTML = '<input type="search" placeholder="Search a symptom or an error message" aria-label="Search symptoms">' +
      '<div class="ts-chips"><button type="button" class="on" data-c="">All</button>' + comps.map(function (c) { return '<button type="button" data-c="' + c + '">' + c + "</button>"; }).join("") + "</div>" +
      '<p class="ts-count"></p>';
    heads[0].parentNode.insertBefore(box, heads[0]);
    var q = "", c = "";
    function apply() {
      var shown = 0;
      sections.forEach(function (s) { var ok = (!c || s.comp === c) && (!q || s.text.indexOf(q) >= 0); s.els.forEach(function (e) { e.hidden = !ok; }); if (ok) shown++; });
      box.querySelector(".ts-count").textContent = shown + " of " + sections.length + " symptoms";
    }
    box.querySelector("input").addEventListener("input", function (e) { q = e.target.value.trim().toLowerCase(); apply(); });
    box.addEventListener("click", function (e) {
      var b = e.target.closest("button[data-c]"); if (!b) return;
      c = b.dataset.c; [].forEach.call(box.querySelectorAll("button"), function (x) { x.classList.toggle("on", x === b); }); apply();
    });
    apply();
  }
  if (window.document$) window.document$.subscribe(init); else document.addEventListener("DOMContentLoaded", init);
})();
