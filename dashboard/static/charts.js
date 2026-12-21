// Petits graphiques SVG sans dépendance : courbes (avec réticule + infobulle) et barres.
// Les libellés venant des données passent par textContent (jamais innerHTML).
const NS = "http://www.w3.org/2000/svg";
const tip = () => document.getElementById("tooltip");

function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}
function niceMax(v) {
  if (!v || v <= 0) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v))), n = v / p;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p;
}
function showTip(evt, title, rows) {
  const t = tip(); t.replaceChildren();
  const h = document.createElement("div"); h.className = "t"; h.textContent = title; t.appendChild(h);
  for (const r of rows) {
    const d = document.createElement("div"); d.className = "r";
    const i = document.createElement("i"); i.style.background = r.color; d.appendChild(i);
    const b = document.createElement("b"); b.textContent = r.value; d.appendChild(b);
    const s = document.createElement("span"); s.textContent = r.label; d.appendChild(s);
    t.appendChild(d);
  }
  t.hidden = false;
  const x = Math.min(evt.clientX + 14, window.innerWidth - t.offsetWidth - 8);
  const y = Math.min(evt.clientY + 14, window.innerHeight - t.offsetHeight - 8);
  t.style.left = x + "px"; t.style.top = y + "px";
}
const hideTip = () => { tip().hidden = true; };
const cssVar = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();

function legend(container, series, rect = false) {
  if (series.length < 2) return;
  const l = document.createElement("div"); l.className = "chart-legend";
  for (const s of series) {
    const sp = document.createElement("span"); const i = document.createElement("i");
    if (rect) i.className = "rect";
    i.style.background = cssVar(s.color); sp.appendChild(i);
    sp.appendChild(document.createTextNode(s.label)); l.appendChild(sp);
  }
  container.appendChild(l);
}
function tableView(container, headers, rows) {
  const d = document.createElement("details"); d.className = "table-view";
  const s = document.createElement("summary"); s.textContent = "Voir les données"; d.appendChild(s);
  const t = document.createElement("table"); const tr = document.createElement("tr");
  headers.forEach((h, i) => { const th = document.createElement("th"); th.textContent = h; if (i) th.className = "n"; tr.appendChild(th); });
  t.appendChild(tr);
  for (const r of rows) {
    const row = document.createElement("tr");
    r.forEach((v, i) => { const td = document.createElement("td"); td.textContent = v ?? "–"; if (i) td.className = "n"; row.appendChild(td); });
    t.appendChild(row);
  }
  d.appendChild(t); container.appendChild(d);
}

// series: [{key, label, color: "--series-1"}] ; data: [{x: label/date, ...}]
function lineChart(container, data, { series, xLabel, yFormat = v => v, xFormat = v => v, height = 240, empty = "Pas encore de données" }) {
  container.replaceChildren();
  if (!data.length) { const p = document.createElement("p"); p.className = "empty"; p.textContent = empty; container.appendChild(p); return; }
  legend(container, series);
  const W = container.clientWidth || 600, H = height, m = { t: 10, r: 90, b: 26, l: 40 };
  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": series.map(s => s.label).join(", ") }, container);
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const ymax = niceMax(Math.max(...data.flatMap(d => series.map(s => d[s.key] ?? 0))) * 1.05);
  const x = i => m.l + (data.length === 1 ? iw / 2 : (i * iw) / (data.length - 1));
  const y = v => m.t + ih - (v / ymax) * ih;
  for (let k = 0; k <= 4; k++) {
    const v = (ymax * k) / 4, yy = y(v);
    el("line", { x1: m.l, x2: m.l + iw, y1: yy, y2: yy, class: k ? "gridline" : "axis" }, svg);
    el("text", { x: m.l - 6, y: yy + 4, "text-anchor": "end" }, svg).textContent = yFormat(v);
  }
  const step = Math.max(1, Math.ceil(data.length / 7));
  data.forEach((d, i) => {
    if (i % step) return;
    el("text", { x: x(i), y: H - 6, "text-anchor": "middle" }, svg).textContent = xFormat(d.x);
  });
  for (const s of series) {
    let path = "", started = false;
    data.forEach((d, i) => { const v = d[s.key]; if (v == null) { started = false; return; }
      path += `${started ? "L" : "M"}${x(i)},${y(v)}`; started = true; });
    el("path", { d: path, fill: "none", stroke: cssVar(s.color), "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, svg);
    const last = [...data].reverse().find(d => d[s.key] != null);
    if (last) {
      const li = data.lastIndexOf(last);
      el("circle", { cx: x(li), cy: y(last[s.key]), r: 4, fill: cssVar(s.color), stroke: cssVar("--surface"), "stroke-width": 2 }, svg);
      s._endY = y(last[s.key]); s._endX = x(li); s._endV = last[s.key];
    }
  }
  // étiquettes directes en bout de courbe (écartées si elles se chevauchent)
  const ends = series.filter(s => s._endY != null).sort((a, b) => a._endY - b._endY);
  for (let i = 1; i < ends.length; i++) if (ends[i]._endY - ends[i - 1]._endY < 14) ends[i]._endY = ends[i - 1]._endY + 14;
  for (const s of ends) {
    el("text", { x: s._endX + 8, y: s._endY + 4, class: "end-label" }, svg).textContent = `${s.label} ${yFormat(s._endV)}`;
  }
  // réticule : suit le pointeur et s'aligne sur le point le plus proche
  const cross = el("line", { y1: m.t, y2: m.t + ih, class: "crosshair", visibility: "hidden" }, svg);
  const hit = el("rect", { x: m.l, y: m.t, width: iw, height: ih, fill: "transparent", tabindex: 0 }, svg);
  const at = i => { const d = data[i]; cross.setAttribute("x1", x(i)); cross.setAttribute("x2", x(i)); cross.setAttribute("visibility", "visible");
    return [xFormat(d.x, true), series.map(s => ({ color: cssVar(s.color), label: s.label, value: d[s.key] == null ? "–" : yFormat(d[s.key]) }))]; };
  hit.addEventListener("pointermove", e => {
    const r = svg.getBoundingClientRect(), px = ((e.clientX - r.left) / r.width) * W;
    const i = Math.max(0, Math.min(data.length - 1, Math.round(((px - m.l) / iw) * (data.length - 1))));
    const [t, rows] = at(i); showTip(e, t, rows);
  });
  hit.addEventListener("pointerleave", () => { cross.setAttribute("visibility", "hidden"); hideTip(); });
  tableView(container, [xLabel, ...series.map(s => s.label)], data.map(d => [xFormat(d.x, true), ...series.map(s => d[s.key] == null ? null : yFormat(d[s.key]))]));
}

// Barres verticales, une seule série (une couleur).
function barChart(container, data, { label, color = "--series-1", yFormat = v => v, height = 240 }) {
  container.replaceChildren();
  if (!data.length) { const p = document.createElement("p"); p.className = "empty"; p.textContent = "Pas encore de données"; container.appendChild(p); return; }
  const W = container.clientWidth || 600, H = height, m = { t: 22, r: 10, b: 28, l: 40 };
  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": label }, container);
  const iw = W - m.l - m.r, ih = H - m.t - m.b, ymax = niceMax(Math.max(...data.map(d => d.v)) * 1.05);
  const y = v => m.t + ih - (v / ymax) * ih;
  for (let k = 0; k <= 4; k++) {
    const v = (ymax * k) / 4;
    el("line", { x1: m.l, x2: m.l + iw, y1: y(v), y2: y(v), class: k ? "gridline" : "axis" }, svg);
    el("text", { x: m.l - 6, y: y(v) + 4, "text-anchor": "end" }, svg).textContent = yFormat(v);
  }
  const bw = Math.min(64, (iw / data.length) * 0.5);
  data.forEach((d, i) => {
    const cx = m.l + (iw / data.length) * (i + 0.5), top = y(d.v), h = m.t + ih - top, r = Math.min(4, h);
    // barre aux coins supérieurs arrondis (4 px), ancrée sur la ligne de base
    const p = `M${cx - bw / 2},${m.t + ih}V${top + r}Q${cx - bw / 2},${top} ${cx - bw / 2 + r},${top}H${cx + bw / 2 - r}Q${cx + bw / 2},${top} ${cx + bw / 2},${top + r}V${m.t + ih}Z`;
    const bar = el("path", { d: p, fill: cssVar(color), class: "bar", tabindex: 0 }, svg);
    el("text", { x: cx, y: top - 6, "text-anchor": "middle", class: "end-label" }, svg).textContent = yFormat(d.v);
    el("text", { x: cx, y: H - 8, "text-anchor": "middle" }, svg).textContent = d.x;
    const show = e => showTip(e, d.x, [{ color: cssVar(color), label, value: yFormat(d.v) }]);
    bar.addEventListener("pointermove", show);
    bar.addEventListener("focus", () => { const b = bar.getBoundingClientRect(); show({ clientX: b.right, clientY: b.top }); });
    bar.addEventListener("pointerleave", hideTip); bar.addEventListener("blur", hideTip);
  });
  tableView(container, ["", label], data.map(d => [d.x, yFormat(d.v)]));
}
