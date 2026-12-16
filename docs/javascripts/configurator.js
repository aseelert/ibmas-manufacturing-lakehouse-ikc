/* Option configurator (kit file, identical in every site).
   Mounts on <div id="configurator" data-src="../assets/options.json"></div>. options.json is written by scripts/options-doc.py.
   You switch options on and off or type values; it shows the resulting .env lines and start command, which options it had to
   switch on because another one requires them, what gets created by itself, and which choices conflict. */
(function () {
  function esc(s) { return String(s).replace(/[&<>"]/g, function (c) { return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]; }); }
  function isToggle(o) { return o.type === "toggle"; }

  function mount(root) {
    fetch(root.dataset.src).then(function (r) { return r.json(); }).then(function (data) { build(root, data); })
      .catch(function () { root.textContent = "The configurator could not load its data. The tables below show every option."; });
  }

  function build(root, data) {
    var opts = {}, order = [];
    data.groups.forEach(function (g) { g.options.forEach(function (o) { opts[o.name] = o; order.push(o.name); }); });
    var chosen = {};                       // what the reader set: name -> value
    var presetId = "";

    function value(n) { return n in chosen ? chosen[n] : (opts[n].default === undefined || opts[n].default === null ? "" : String(opts[n].default)); }
    function active(n) {                    // an option counts as "in use" when a toggle is on, or a value differs from its default
      var o = opts[n], v = value(n);
      if (isToggle(o)) return v === "true";
      return v !== "" && n in chosen && v !== String(o.default == null ? "" : o.default);
    }

    function resolve() {                    // switch on what is required, until nothing changes
      var auto = {}, changed = true, guard = 0;
      while (changed && guard++ < 50) {
        changed = false;
        order.forEach(function (n) {
          if (!active(n)) return;
          (opts[n].requires || []).forEach(function (r) {
            if (!opts[r]) return;
            if (isToggle(opts[r]) && value(r) !== "true") { chosen[r] = "true"; auto[r] = (auto[r] || []).concat(n); changed = true; }
            else if (!isToggle(opts[r]) && value(r) === "") { auto[r] = (auto[r] || []).concat(n); }
          });
        });
      }
      return auto;
    }

    function render() {
      var auto = resolve();
      var env = [], flags = [], creates = [], needs = [], conflicts = [];
      order.forEach(function (n) {
        var o = opts[n];
        if (!active(n)) return;
        var line = o.as === "flag" ? null : n + "=" + value(n);
        if (o.as === "flag") flags.push(isToggle(o) ? o.flag : (o.flag + " " + value(n))); else env.push(line);
        (o.creates || []).forEach(function (c) { creates.push([c, n]); });
        (o.needs || []).forEach(function (c) { needs.push([c, n]); });
        (o.conflicts || []).forEach(function (c) { if (opts[c] && active(c)) conflicts.push([n, c]); });
      });
      var cmd = (data.command || "").trim();
      if (presetId) { var p = data.presets.filter(function (x) { return x.id === presetId; })[0]; if (p && p.command) cmd = p.command; }
      var full = (cmd + (flags.length ? " " + flags.join(" ") : "")).trim();

      var h = '<div class="cfg-presets"><span>Start from:</span>';
      h += '<button type="button" data-preset="" class="' + (presetId === "" ? "on" : "") + '">Defaults</button>';
      data.presets.forEach(function (p) { h += '<button type="button" data-preset="' + esc(p.id) + '" title="' + esc(p.description || "") + '" class="' + (presetId === p.id ? "on" : "") + '">' + esc(p.title) + "</button>"; });
      h += "</div>";
      data.groups.forEach(function (g) {
        h += '<details class="cfg-group"' + (g.open ? " open" : "") + "><summary>" + esc(g.title) + "</summary>";
        g.options.forEach(function (o) {
          var n = o.name, a = auto[n] ? ' <em class="cfg-auto">switched on because ' + auto[n].map(function (x) { return "<code>" + esc(x) + "</code>"; }).join(", ") + " needs it</em>" : "";
          h += '<div class="cfg-row"><label><code>' + esc(n) + "</code>" + (o.required ? ' <strong class="cfg-req">required</strong>' : "") + a + "</label>";
          if (isToggle(o)) h += '<input type="checkbox" data-opt="' + esc(n) + '"' + (value(n) === "true" ? " checked" : "") + ">";
          else h += '<input type="text" data-opt="' + esc(n) + '" value="' + esc(n in chosen ? chosen[n] : "") + '" placeholder="' + esc(o.default == null || o.default === "" ? (o.example || "") : o.default) + '">';
          h += '<small>' + esc(o.meaning || "") + "</small>";
          if (isToggle(o) && (o.enabled || o.disabled)) h += '<small class="cfg-onoff">' + (value(n) === "true" ? "<b>On:</b> " + esc(o.enabled || "") : "<b>Off:</b> " + esc(o.disabled || "")) + "</small>";
          h += "</div>";
        });
        h += "</details>";
      });
      h += '<div class="cfg-out"><div><b>.env</b><pre><code>' + esc(env.length ? env.join("\n") : "# nothing to change: the defaults are used") + "</code></pre></div>";
      h += "<div><b>Start</b><pre><code>" + esc(full || "# see Quick start") + "</code></pre></div></div>";
      if (conflicts.length) h += '<div class="cfg-warn"><b>Conflict:</b> ' + conflicts.map(function (c) { return "<code>" + esc(c[0]) + "</code> and <code>" + esc(c[1]) + "</code> do not work together"; }).join("; ") + ".</div>";
      if (needs.length) h += '<div class="cfg-note"><b>You also need:</b> ' + needs.map(function (c) { return esc(c[0]) + " (for <code>" + esc(c[1]) + "</code>)"; }).join("; ") + ".</div>";
      if (creates.length) h += '<div class="cfg-note"><b>Created for you:</b> ' + creates.map(function (c) { return esc(c[0]) + " (by <code>" + esc(c[1]) + "</code>)"; }).join("; ") + ".</div>";
      root.innerHTML = h;
    }

    root.addEventListener("click", function (e) {
      var b = e.target.closest("button[data-preset]"); if (!b) return;
      presetId = b.dataset.preset; chosen = {};
      var p = data.presets.filter(function (x) { return x.id === presetId; })[0];
      if (p) Object.keys(p.set || {}).forEach(function (k) { chosen[k] = String(p.set[k]); });
      render();
    });
    root.addEventListener("change", function (e) {
      var i = e.target.closest("[data-opt]"); if (!i) return;
      var n = i.dataset.opt;
      if (i.type === "checkbox") chosen[n] = i.checked ? "true" : "false";
      else if (i.value === "") delete chosen[n]; else chosen[n] = i.value;
      presetId = ""; render();
    });
    render();
  }

  function init() { var r = document.getElementById("configurator"); if (r && !r.dataset.ready) { r.dataset.ready = "1"; mount(r); } }
  if (window.document$) window.document$.subscribe(init); else document.addEventListener("DOMContentLoaded", init);
})();
