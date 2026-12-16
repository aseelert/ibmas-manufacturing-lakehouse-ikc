/* Clickable lineage (kit file). The SVG comes from scripts/lineage.py: nodes are <g class="ln-node" data-id>, edges are
   <path class="ln-e" data-from data-to>. Hover or focus a node to light up everything upstream and downstream of it;
   nodes and number badges with an href are links to the table row or the SQL block. */
(function () {
  function related(svg, id) {
    var edges = [].slice.call(svg.querySelectorAll(".ln-e[data-from]")), seen = {}, hit = {};
    seen[id] = true;
    [["data-from", "data-to"], ["data-to", "data-from"]].forEach(function (dir) {   // downstream, then upstream
      var todo = [id], done = {};
      while (todo.length) {
        var cur = todo.pop(); if (done[cur]) continue; done[cur] = true;
        edges.forEach(function (e) { if (e.getAttribute(dir[0]) === cur) { hit[edges.indexOf(e)] = true; seen[e.getAttribute(dir[1])] = true; todo.push(e.getAttribute(dir[1])); } });
      }
    });
    return {nodes: seen, edges: hit, list: edges};
  }
  function wire(svg) {
    function on(id) {
      var r = related(svg, id);
      svg.classList.add("ln-focus");
      [].forEach.call(svg.querySelectorAll(".ln-node"), function (n) { n.classList.toggle("ln-hl", !!r.nodes[n.dataset.id]); });
      r.list.forEach(function (e, i) { e.classList.toggle("ln-hl", !!r.edges[i]); });
      [].forEach.call(svg.querySelectorAll(".ln-b"), function (b) { b.classList.toggle("ln-hl", !!(b.dataset.edge && r.edges[b.dataset.edge])); });
    }
    function off() { svg.classList.remove("ln-focus"); [].forEach.call(svg.querySelectorAll(".ln-hl"), function (x) { x.classList.remove("ln-hl"); }); }
    [].forEach.call(svg.querySelectorAll(".ln-node[data-id]"), function (n) {
      n.setAttribute("tabindex", "0");
      n.addEventListener("mouseenter", function () { on(n.dataset.id); });
      n.addEventListener("focus", function () { on(n.dataset.id); });
      n.addEventListener("mouseleave", off); n.addEventListener("blur", off);
    });
  }
  function links(svg) {            // a box links to the page that explains it: resolve "governance/ikc/" against the site root
    var scope = window.__md_scope;
    if (!scope) return;
    [].forEach.call(svg.querySelectorAll("a[data-doc]"), function (a) { a.setAttribute("href", new URL(a.dataset.doc, scope).href); });
  }
  function init() { [].forEach.call(document.querySelectorAll("svg.ln"), function (s) { if (!s.dataset.ready) { s.dataset.ready = "1"; links(s); wire(s); } }); }
  if (window.document$) window.document$.subscribe(init); else document.addEventListener("DOMContentLoaded", init);
})();
