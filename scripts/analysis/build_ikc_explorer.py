#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  build_ikc_explorer.py — render the IKC graph as a standalone explorer page
#
#  Location  : scripts/analysis/build_ikc_explorer.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Turn scripts/analysis/ikc_graph.json into a self-contained relationship explorer.

The governance model is a graph — 123 artifacts and ~250 edges — and the question
people actually ask of it is a path question: which data class classifies which
term, what is that term part of, which rule governs it. A table cannot answer
that; a static diagram of 123 nodes is unreadable. So this emits one HTML file
with the graph embedded and a force layout that settles into its own shape, and
lets the reader filter, search and follow a node's neighbourhood.

Regenerate after any governance change:
    .venv/bin/python scripts/analysis/export_ikc_graph.py
    .venv/bin/python scripts/analysis/build_ikc_explorer.py
"""
import json
import os

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GRAPH = os.path.join(REPO, "scripts", "analysis", "ikc_graph.json")
OUT = os.path.join(REPO, "docs", "assets", "dashboards", "ikc-explorer.html")

HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>IKC Relationship Explorer</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500&family=IBM+Plex+Sans:wght@400;500;600&display=swap">
<style>
:root{
  --bg:#f4f6f9; --surf:#fff; --ink:#0f141b; --ink2:#4b5563; --ink3:#7a8595;
  --rule:#dbe1ea; --accent:#0f62fe;
  --n-category:#2a78d6; --n-term:#1baf7a; --n-dataclass:#eb6834;
  --n-classification:#4a3aa7; --n-rule:#eda100;
  --e-faint:#c9d1de; --e-strong:#eb6834; --e-type:#2a78d6; --e-part:#008300;
  --e-rel:#8894a6; --e-syn:#4a3aa7;
}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){
  --bg:#0d1116; --surf:#151a21; --ink:#eef2f7; --ink2:#a5b0bd; --ink3:#79838f;
  --rule:#262e38; --accent:#5598e7; --e-faint:#2b333e; --e-rel:#5c6674;
  --n-category:#3987e5; --n-term:#199e70; --n-dataclass:#d95926;
  --n-classification:#9085e9; --n-rule:#c98500;
}}
:root[data-theme="dark"]{
  --bg:#0d1116; --surf:#151a21; --ink:#eef2f7; --ink2:#a5b0bd; --ink3:#79838f;
  --rule:#262e38; --accent:#5598e7; --e-faint:#2b333e; --e-rel:#5c6674;
  --n-category:#3987e5; --n-term:#199e70; --n-dataclass:#d95926;
  --n-classification:#9085e9; --n-rule:#c98500;
}
*{box-sizing:border-box}
html,body{margin:0;height:100%}
body{background:var(--bg);color:var(--ink);
  font-family:"IBM Plex Sans",system-ui,sans-serif;font-size:13px;display:flex;flex-direction:column}
header{padding:12px 16px;border-bottom:1px solid var(--rule);background:var(--surf);
  display:flex;gap:16px;align-items:center;flex-wrap:wrap}
h1{margin:0;font-size:15px;font-weight:600;letter-spacing:-.01em}
.sub{color:var(--ink3);font-size:12px}
.controls{display:flex;gap:14px;align-items:center;flex-wrap:wrap;margin-left:auto}
input[type=search]{font:inherit;padding:5px 9px;border:1px solid var(--rule);border-radius:5px;
  background:var(--bg);color:var(--ink);width:190px}
input[type=search]:focus{outline:2px solid var(--accent);outline-offset:1px}
.chips{display:flex;gap:5px;flex-wrap:wrap}
.chip{font-family:"IBM Plex Mono",monospace;font-size:10.5px;padding:3px 8px;border-radius:99px;
  border:1px solid var(--rule);background:var(--bg);color:var(--ink2);cursor:pointer;
  display:inline-flex;align-items:center;gap:5px;user-select:none}
.chip[aria-pressed="true"]{color:var(--ink);border-color:currentColor}
.chip .dot{width:8px;height:8px;border-radius:50%;flex:none}
.chip .bar{width:12px;height:3px;border-radius:2px;flex:none}
.chip[aria-pressed="false"]{opacity:.38}
main{flex:1;position:relative;min-height:0}
canvas{display:block;width:100%;height:100%;cursor:grab}
canvas.drag{cursor:grabbing}
#panel{position:absolute;top:12px;right:12px;width:280px;max-height:calc(100% - 24px);
  overflow:auto;background:var(--surf);border:1px solid var(--rule);border-radius:8px;
  padding:13px 15px;box-shadow:0 4px 18px rgba(16,24,40,.10);display:none}
#panel.on{display:block}
#panel h2{margin:0 0 2px;font-size:14px;font-weight:600}
#panel .kind{font-family:"IBM Plex Mono",monospace;font-size:10.5px;letter-spacing:.06em;
  text-transform:uppercase;color:var(--ink3)}
#panel .desc{color:var(--ink2);font-size:12px;margin:8px 0 10px;line-height:1.5}
#panel h3{margin:10px 0 4px;font-size:10.5px;font-family:"IBM Plex Mono",monospace;
  letter-spacing:.08em;text-transform:uppercase;color:var(--ink3)}
#panel ul{margin:0;padding-left:0;list-style:none}
#panel li{padding:2px 0;font-size:12px;color:var(--ink2);cursor:pointer}
#panel li:hover{color:var(--accent);text-decoration:underline}
#panel li .rk{font-family:"IBM Plex Mono",monospace;font-size:10px;color:var(--ink3)}
#hint{position:absolute;left:12px;bottom:12px;color:var(--ink3);font-size:11.5px;
  background:var(--surf);border:1px solid var(--rule);border-radius:6px;padding:6px 10px}
button.reset{font:inherit;font-size:11.5px;padding:5px 10px;border:1px solid var(--rule);
  border-radius:5px;background:var(--bg);color:var(--ink2);cursor:pointer}
button.reset:hover{color:var(--ink)}
</style>
</head>
<body>
<header>
  <div>
    <h1>IKC Relationship Explorer</h1>
    <div class="sub" id="stats"></div>
  </div>
  <div class="controls">
    <input type="search" id="q" placeholder="Search artifacts…" aria-label="Search artifacts">
    <div class="chips" id="nodeChips"></div>
    <div class="chips" id="edgeChips"></div>
    <button class="reset" id="reset">Reset view</button>
  </div>
</header>
<main>
  <canvas id="c"></canvas>
  <aside id="panel" aria-live="polite"></aside>
  <div id="hint">Drag to pan · scroll to zoom · click a node to inspect · drag a node to pin it</div>
</main>
<script>
const DATA = /*__GRAPH__*/{"nodes":[],"edges":[]};

const NODE_KINDS = [
  ['category',       'Category',       '--n-category'],
  ['glossary_term',  'Business term',  '--n-term'],
  ['data_class',     'Data class',     '--n-dataclass'],
  ['classification', 'Classification', '--n-classification'],
  ['rule',           'Rule',           '--n-rule'],
];
// Edge styling carries meaning: the data-class binding is the relationship the
// model exists to express, so it is the only one drawn in a saturated colour.
const EDGE_KINDS = [
  ['classifies',  'classifies',   '--e-strong', 2.0],
  ['is_type_of',  'is a type of', '--e-type',   1.5],
  ['has_type_of', 'has type',     '--e-type',   1.0],
  ['is_part_of',  'is part of',   '--e-part',   1.5],
  ['has_part_of', 'has part',     '--e-part',   1.0],
  ['related',     'related',      '--e-rel',    1.0],
  ['synonym',     'synonym',      '--e-syn',    1.2],
  ['in_category', 'in category',  '--e-faint',  0.8],
];
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();

const nodes = DATA.nodes.map(n => ({...n, x:0, y:0, vx:0, vy:0, pinned:false}));
const byId = new Map(nodes.map(n => [n.id, n]));
const edges = DATA.edges.filter(e => byId.has(e.s) && byId.has(e.t))
                        .map(e => ({...e, a:byId.get(e.s), b:byId.get(e.t)}));
nodes.forEach(n => n.deg = 0);
edges.forEach(e => { e.a.deg++; e.b.deg++; });

const nodeOn = new Set(NODE_KINDS.map(k => k[0]));
const edgeOn = new Set(EDGE_KINDS.map(k => k[0]));
let query = '', selected = null, hover = null;

// ── seed layout: categories on a ring, their members around them ───────────
const cats = nodes.filter(n => n.type === 'category');
cats.forEach((c, i) => {
  const a = (i / cats.length) * Math.PI * 2;
  c.x = Math.cos(a) * 430; c.y = Math.sin(a) * 430;
  // Categories are the frame of the picture. Left free they drift out of view
  // once 'in category' is hidden, taking their members with them, and the graph
  // reads as scattered dots. Anchored, every other node settles around a stable
  // landmark the reader can navigate by.
  c.pinned = true; c.anchor = true;
});
const homeOf = new Map();
edges.filter(e => e.kind === 'in_category').forEach(e => homeOf.set(e.b.id, e.a));
nodes.filter(n => n.type !== 'category').forEach((n, i) => {
  const h = homeOf.get(n.id);
  const a = (i * 2.399);                       // golden-angle scatter
  const r = 60 + (i % 7) * 16;
  n.x = (h ? h.x : 0) + Math.cos(a) * r;
  n.y = (h ? h.y : 0) + Math.sin(a) * r;
});

const cv = document.getElementById('c'), ctx = cv.getContext('2d');
let W = 0, H = 0, dpr = 1, tx = 0, ty = 0, scale = 1;
function resize(){
  dpr = Math.min(2, window.devicePixelRatio || 1);
  W = cv.clientWidth; H = cv.clientHeight;
  cv.width = W * dpr; cv.height = H * dpr;
  ctx.setTransform(dpr,0,0,dpr,0,0);
}
new ResizeObserver(resize).observe(cv);

// ── force simulation ───────────────────────────────────────────────────────
let alpha = 1;
function step(){
  if (alpha < 0.005) return;
  alpha *= 0.988;
  const k = alpha;
  for (const e of edges){
    if (!edgeOn.has(e.kind)) continue;
    const rest = e.kind === 'in_category' ? 74 : 108;
    let dx = e.b.x - e.a.x, dy = e.b.y - e.a.y;
    let d = Math.hypot(dx, dy) || 0.01;
    const f = ((d - rest) / d) * 0.055 * k;
    const fx = dx * f, fy = dy * f;
    if (!e.a.pinned){ e.a.vx += fx; e.a.vy += fy; }
    if (!e.b.pinned){ e.b.vx -= fx; e.b.vy -= fy; }
  }
  for (let i = 0; i < nodes.length; i++){
    const a = nodes[i];
    for (let j = i + 1; j < nodes.length; j++){
      const b = nodes[j];
      let dx = b.x - a.x, dy = b.y - a.y;
      let d2 = dx*dx + dy*dy;
      if (d2 > 90000 || d2 === 0) continue;
      const f = (1500 / d2) * k;
      const fx = dx * f, fy = dy * f;
      if (!a.pinned){ a.vx -= fx; a.vy -= fy; }
      if (!b.pinned){ b.vx += fx; b.vy += fy; }
    }
  }
  for (const n of nodes){
    if (n.pinned) { n.vx = n.vy = 0; continue; }
    n.vx -= n.x * 0.0016 * k; n.vy -= n.y * 0.0016 * k;   // gentle centring
    n.vx *= 0.86; n.vy *= 0.86;
    n.x += n.vx; n.y += n.vy;
  }
}

const radius = n => n.type === 'category' ? 11 : 4 + Math.min(6, Math.sqrt(n.deg) * 1.5);
const visible = n => nodeOn.has(n.type);
const matches = n => query && (n.name || '').toLowerCase().includes(query);

function neighbours(n){
  const out = [];
  for (const e of edges){
    if (!edgeOn.has(e.kind)) continue;
    if (e.a === n) out.push({node:e.b, kind:e.kind, dir:'→'});
    else if (e.b === n) out.push({node:e.a, kind:e.kind, dir:'←'});
  }
  return out;
}

function draw(){
  step();
  ctx.clearRect(0,0,W,H);
  ctx.save();
  ctx.translate(W/2 + tx, H/2 + ty); ctx.scale(scale, scale);

  const focus = selected || hover;
  const near = focus ? new Set(neighbours(focus).map(o => o.node.id).concat([focus.id])) : null;

  for (const [kind, , varName, width] of EDGE_KINDS){
    if (!edgeOn.has(kind)) continue;
    ctx.strokeStyle = css(varName); ctx.lineWidth = width / scale;
    ctx.beginPath();
    for (const e of edges){
      if (e.kind !== kind || !visible(e.a) || !visible(e.b)) continue;
      ctx.globalAlpha = near ? (near.has(e.a.id) && near.has(e.b.id) ? 1 : 0.07) : 0.55;
      ctx.moveTo(e.a.x, e.a.y); ctx.lineTo(e.b.x, e.b.y);
      ctx.stroke(); ctx.beginPath();
    }
  }
  ctx.globalAlpha = 1;

  for (const n of nodes){
    if (!visible(n)) continue;
    const dim = near ? !near.has(n.id) : false;
    const hit = matches(n);
    ctx.globalAlpha = dim && !hit ? 0.12 : 1;
    ctx.beginPath();
    ctx.arc(n.x, n.y, radius(n) + (hit ? 3 : 0), 0, Math.PI*2);
    ctx.fillStyle = css('--n-' + (n.type === 'glossary_term' ? 'term'
                       : n.type === 'data_class' ? 'dataclass' : n.type));
    ctx.fill();
    if (n === selected || hit){
      ctx.lineWidth = 2 / scale; ctx.strokeStyle = css('--ink'); ctx.stroke();
    }
    const showLabel = n.type === 'category' || hit || n === focus ||
                      (near && near.has(n.id)) || scale > 1.5;
    if (showLabel && n.name){
      ctx.globalAlpha = dim && !hit ? 0.2 : 1;
      ctx.fillStyle = css('--ink');
      ctx.font = `${n.type==='category' ? 600 : 400} ${(n.type==='category'?12:10.5)/scale}px "IBM Plex Sans", system-ui`;
      ctx.textAlign = 'center';
      const dy = n.type === 'category' ? radius(n) + 13/scale : -(radius(n) + 4/scale);
      ctx.fillText(n.name, n.x, n.y + dy);
    }
  }
  ctx.restore();
  requestAnimationFrame(draw);
}

// ── interaction ────────────────────────────────────────────────────────────
const toWorld = (px, py) => ({x:(px - W/2 - tx)/scale, y:(py - H/2 - ty)/scale});
function pick(px, py){
  const p = toWorld(px, py);
  let best = null, bd = 1e9;
  for (const n of nodes){
    if (!visible(n)) continue;
    const d = Math.hypot(n.x - p.x, n.y - p.y);
    if (d < radius(n) + 6 && d < bd){ bd = d; best = n; }
  }
  return best;
}
let dragging = null, panning = false, lx = 0, ly = 0;
cv.addEventListener('mousedown', ev => {
  const n = pick(ev.offsetX, ev.offsetY);
  lx = ev.offsetX; ly = ev.offsetY;
  if (n){ dragging = n; n.pinned = true; } else { panning = true; cv.classList.add('drag'); }
});
cv.addEventListener('mousemove', ev => {
  if (dragging){
    const p = toWorld(ev.offsetX, ev.offsetY);
    dragging.x = p.x; dragging.y = p.y; alpha = Math.max(alpha, 0.25);
  } else if (panning){
    tx += ev.offsetX - lx; ty += ev.offsetY - ly; lx = ev.offsetX; ly = ev.offsetY;
  } else {
    const n = pick(ev.offsetX, ev.offsetY);
    if (n !== hover){ hover = n; }
  }
});
addEventListener('mouseup', () => { dragging = null; panning = false; cv.classList.remove('drag'); });
// double-click frees an anchored category if the reader wants to rearrange
cv.addEventListener('dblclick', ev => { const n = pick(ev.offsetX, ev.offsetY);
  if (n && n.anchor){ n.pinned = false; alpha = Math.max(alpha, 0.4); } });
cv.addEventListener('click', ev => {
  const n = pick(ev.offsetX, ev.offsetY);
  selected = (n === selected) ? null : n;
  showPanel();
});
cv.addEventListener('wheel', ev => {
  ev.preventDefault();
  const f = Math.exp(-ev.deltaY * 0.0012);
  const p = toWorld(ev.offsetX, ev.offsetY);
  scale = Math.min(4, Math.max(0.25, scale * f));
  const q = toWorld(ev.offsetX, ev.offsetY);
  tx += (q.x - p.x) * scale; ty += (q.y - p.y) * scale;
}, {passive:false});

const panel = document.getElementById('panel');
const LABEL = Object.fromEntries(EDGE_KINDS.map(k => [k[0], k[1]]));
function showPanel(){
  if (!selected){ panel.className = ''; return; }
  const ns = neighbours(selected);
  const group = {};
  for (const o of ns) (group[o.kind] ||= []).push(o);
  const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  panel.innerHTML =
    `<div class="kind">${esc(selected.type.replace('_',' '))}${selected.cat ? ' · ' + esc(selected.cat) : ''}</div>` +
    `<h2>${esc(selected.name)}</h2>` +
    (selected.desc ? `<div class="desc">${esc(selected.desc)}</div>` : '') +
    Object.entries(group).map(([k, list]) =>
      `<h3>${esc(LABEL[k] || k)} (${list.length})</h3><ul>` +
      list.map(o => `<li data-id="${esc(o.node.id)}"><span class="rk">${o.dir}</span> ${esc(o.node.name)}</li>`).join('') +
      `</ul>`).join('');
  panel.className = 'on';
  panel.querySelectorAll('li[data-id]').forEach(li =>
    li.addEventListener('click', () => { selected = byId.get(li.dataset.id); showPanel(); }));
}

function chip(label, colorVar, on, shape, onToggle){
  const b = document.createElement('button');
  b.className = 'chip'; b.type = 'button'; b.setAttribute('aria-pressed', on);
  b.innerHTML = `<i class="${shape}" style="background:var(${colorVar})"></i>${label}`;
  b.addEventListener('click', () => {
    const next = b.getAttribute('aria-pressed') !== 'true';
    b.setAttribute('aria-pressed', next); onToggle(next); alpha = Math.max(alpha, 0.3);
  });
  return b;
}
const nc = document.getElementById('nodeChips'), ec = document.getElementById('edgeChips');
NODE_KINDS.forEach(([k, label, v]) => nc.appendChild(chip(label, v, true, 'dot',
  on => on ? nodeOn.add(k) : nodeOn.delete(k))));
EDGE_KINDS.forEach(([k, label, v]) => ec.appendChild(chip(label, v, true, 'bar',
  on => on ? edgeOn.add(k) : edgeOn.delete(k))));

document.getElementById('q').addEventListener('input', e => { query = e.target.value.trim().toLowerCase(); });
function fit(pad = 40){
  const vis = nodes.filter(visible);
  if (!vis.length) return;
  // Frame the 2nd-98th percentile, not the extremes: a couple of loosely bound
  // nodes drift far out and, if included, shrink the whole graph to a clump in
  // the middle of an empty canvas.
  const q = (arr, p) => { const a = [...arr].sort((m,n) => m-n);
    return a[Math.min(a.length-1, Math.max(0, Math.round((a.length-1)*p)))]; };
  const xs = vis.map(n => n.x), ys = vis.map(n => n.y);
  const x0 = q(xs,0.02), x1 = q(xs,0.98);
  const y0 = q(ys,0.02), y1 = q(ys,0.98);
  const w = Math.max(1, x1 - x0), h = Math.max(1, y1 - y0);
  scale = Math.min(4, Math.max(0.2, Math.min((W - pad*2)/w, (H - pad*2)/h)));
  tx = -((x0 + x1)/2) * scale;
  ty = -((y0 + y1)/2) * scale;
}
document.getElementById('reset').addEventListener('click', () => {
  selected = null; alpha = 1;
  nodes.forEach(n => { if (!n.anchor) n.pinned = false; });
  showPanel(); setTimeout(fit, 400);
});

document.getElementById('stats').textContent =
  `${nodes.length} artifacts · ${edges.length} relationships · read live from IKC`;
resize(); draw();
// The layout needs a moment to unfold before it can be framed; fit once it has
// mostly settled, then again as it finishes creeping.
setTimeout(() => fit(), 1200);
setTimeout(() => fit(), 3200);
</script>
</body>
</html>
"""


def main():
    with open(GRAPH, encoding="utf-8") as fh:
        graph = json.load(fh)
    payload = json.dumps(graph, ensure_ascii=False, separators=(",", ":"))
    html = HTML.replace('/*__GRAPH__*/{"nodes":[],"edges":[]}', payload)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        fh.write(html)
    print(f"{len(graph['nodes'])} nodes, {len(graph['edges'])} edges")
    print(f"wrote {os.path.relpath(OUT, REPO)} ({len(html)//1024} KB)")


if __name__ == "__main__":
    main()
