// Tableau de bord SmartBike : récupère /api/* et dessine la page. Rafraîchi toutes les 60 s.
const state = { live: null, zone: "", show: "all", map: null, layer: null, tiles: null };
const fmt = new Intl.NumberFormat("fr-FR");
const pct = v => `${fmt.format(v)} %`;
const hm = iso => iso ? iso.slice(11, 16) : "–";
const dayHm = iso => { if (!iso) return "–"; const d = new Date(iso); return `${d.toLocaleDateString("fr-FR", { weekday: "short", day: "numeric" })} ${iso.slice(11, 16)}`; };
const STATE = { vide: { color: "--crit", icon: "⚠", label: "risque vide" },
                pleine: { color: "--serious", icon: "▲", label: "risque pleine" },
                normal: { color: "--neutral", icon: "", label: "normal" } };
const RAIN = { sec: "Temps sec", pluie_faible: "Pluie faible", pluie_forte: "Forte pluie" };
const PERIOD = { nuit: "Nuit (0 h – 6 h)", pointe_matin: "Pointe du matin (7 h – 9 h)", journee: "Journée (10 h – 15 h)",
                 pointe_soir: "Pointe du soir (16 h – 19 h)", soiree: "Soirée (20 h – 23 h)" };
const BASE = { baseline: "Persistance", baseline_persistance: "Persistance", baseline_semaine: "Même heure, sem. passée" };

function node(tag, cls, text) { const e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; }
async function getJSON(url) { const r = await fetch(url); if (!r.ok) throw new Error(url); return r.json(); }

// ------------------------------------------------------------------ indicateurs
function kpi(label, value, note, cls = "") {
  const k = node("div", "kpi " + cls);
  k.appendChild(node("div", "label", label));
  k.appendChild(node("div", "value", value));
  if (note) { const n = node("div", "note"); if (note instanceof Node) n.appendChild(note); else n.textContent = note; k.appendChild(n); }
  return k;
}
function filtered() {
  const st = state.live.stations.filter(s => !state.zone || s.region === state.zone);
  return state.show === "all" ? st : st.filter(s => s.state_pred === state.show);
}
function renderKpis() {
  const box = document.getElementById("kpis"); box.replaceChildren();
  const st = state.live.stations.filter(s => !state.zone || s.region === state.zone);
  const n = c => st.filter(c).length;
  const k = state.live.kpi;
  box.appendChild(kpi("Stations suivies", fmt.format(st.length), "en service, dernière mesure < 30 min"));
  box.appendChild(kpi("Vides maintenant", fmt.format(n(s => s.state_now === "vide")), "aucun vélo à louer"));
  box.appendChild(kpi("Pleines maintenant", fmt.format(n(s => s.state_now === "pleine")), "aucune borne libre"));
  box.appendChild(kpi("⚠ Vides dans 30 min", fmt.format(n(s => s.state_pred === "vide")), "alertes du modèle", "crit"));
  box.appendChild(kpi("▲ Pleines dans 30 min", fmt.format(n(s => s.state_pred === "pleine")), "alertes du modèle"));
  let note = "en attente de vérification";
  if (k.mae_model != null) {
    const better = k.mae_model <= k.mae_persistence;
    note = node("span", "badge " + (better ? "good-text" : "crit-text"),
      `${better ? "✓" : "✗"} persistance : ${fmt.format(k.mae_persistence)} · ${fmt.format(k.health_checked)} stations`);
  }
  box.appendChild(kpi("Erreur du modèle (vélos)", k.mae_model == null ? "–" : fmt.format(k.mae_model), note));
}

// ------------------------------------------------------------------ carte
function popup(s) {
  const d = node("div", "popup");
  d.appendChild(node("b", null, s.name || s.short_name));
  const row = (a, b) => { const r = node("div", "row"); r.appendChild(node("span", null, a)); r.appendChild(node("span", null, b)); d.appendChild(r); };
  row("Vélos maintenant", `${s.bikes_last} / ${s.places}`);
  row("Prévu dans 30 min", `${fmt.format(s.bikes_pred)}`);
  row("Risque vide", pct(Math.round(s.p_empty * 100)));
  row("Risque pleine", pct(Math.round(s.p_full * 100)));
  row("État prévu", `${STATE[s.state_pred].icon} ${STATE[s.state_pred].label}`);
  return d;
}
function initMap() {
  state.map = L.map("map", { zoomControl: true, preferCanvas: true }).setView([40.735, -73.98], 12);
  setTiles();
  state.layer = L.layerGroup().addTo(state.map);
}
function setTiles() {
  const dark = document.documentElement.dataset.theme === "dark" ||
    (!document.documentElement.dataset.theme && matchMedia("(prefers-color-scheme: dark)").matches);
  if (state.tiles) state.map.removeLayer(state.tiles);
  // fonds de carte gris (sans clé d'API) : les couleurs des stations restent lisibles
  const base = dark ? "Canvas/World_Dark_Gray_Base" : "Canvas/World_Light_Gray_Base";
  state.tiles = L.tileLayer(`https://server.arcgisonline.com/ArcGIS/rest/services/${base}/MapServer/tile/{z}/{y}/{x}`,
    { attribution: "Fond de carte © Esri, HERE, Garmin, © OpenStreetMap", maxZoom: 16 }).addTo(state.map);
}
function renderMap() {
  state.layer.clearLayers();
  // stations normales dessinées d'abord, les alertes par-dessus (les plus risquées en dernier)
  const st = filtered().sort((a, b) => (a.state_pred !== "normal") - (b.state_pred !== "normal") || a.risk - b.risk);
  for (const s of st) {
    const c = getComputedStyle(document.documentElement).getPropertyValue(STATE[s.state_pred].color).trim();
    const alert = s.state_pred !== "normal";
    L.circleMarker([s.lat, s.lon], { radius: alert ? 6 : 3.5, color: getComputedStyle(document.documentElement).getPropertyValue("--surface").trim(),
      weight: alert ? 2 : 1, fillColor: c, fillOpacity: alert ? 0.95 : 0.55 }).bindPopup(popup(s)).addTo(state.layer);
  }
  const top = state.live.top20.filter(t => !state.zone || t.region === state.zone);
  for (const t of top) {
    if (t.lat == null) continue;
    const icon = L.divIcon({ className: "", html: `<span class="pin">${Number(t.rank)}</span>`, iconSize: [22, 22], iconAnchor: [11, 11] });
    const s = state.live.stations.find(x => x.short_name === t.short_name);
    const m = L.marker([t.lat, t.lon], { icon, zIndexOffset: 1000, keyboard: true, title: `${t.rank}. ${t.name}` }).addTo(state.layer);
    if (s) m.bindPopup(popup(s));
    t._marker = m;
  }
}

// ------------------------------------------------------------------ top 20
function renderTop() {
  const ol = document.getElementById("top20"); ol.replaceChildren();
  const top = state.live.top20.filter(t => !state.zone || t.region === state.zone);
  if (!top.length) { ol.appendChild(node("li", "empty", "Aucune station à risque dans cette zone")); return; }
  for (const t of top) {
    const li = node("li"); li.tabIndex = 0;
    li.appendChild(node("span", "rank", t.rank));
    const mid = node("div"); mid.appendChild(node("div", "name", t.name || t.short_name));
    mid.appendChild(node("div", "meta", `${t.bikes_last} vélos / ${t.places} places → ${fmt.format(t.bikes_pred)} prévus`));
    li.appendChild(mid);
    const kind = t.action.startsWith("apporter") ? "vide" : "pleine";
    const act = node("div", "act");
    act.appendChild(node("span", "tag " + kind, `${STATE[kind].icon} ${kind === "vide" ? "va se vider" : "va être pleine"}`));
    act.appendChild(node("span", "move", `${kind === "vide" ? "+" : "−"}${t.bikes_to_move} vélos`));
    li.appendChild(act);
    const go = () => { if (t._marker) { state.map.setView([t.lat, t.lon], 15); t._marker.openPopup(); } };
    li.addEventListener("click", go); li.addEventListener("keydown", e => { if (e.key === "Enter") go(); });
    ol.appendChild(li);
  }
}

// ------------------------------------------------------------------ graphiques temps réel
async function loadTimeline() {
  const d = await getJSON("/api/timeline");
  lineChart(document.getElementById("chart-timeline"), d.timeline.map(r => ({ x: r.t, vide: r.vide, pleine: r.pleine })), {
    series: [{ key: "vide", label: "Vides", color: "--series-1" }, { key: "pleine", label: "Pleines", color: "--series-2" }],
    xLabel: "Heure (New York)", yFormat: v => `${Math.round(v * 10) / 10} %`, xFormat: (v, long) => long ? dayHm(v) : hm(v),
    empty: "La collecte vient de démarrer : la courbe apparaîtra après quelques quarts d'heure.",
  });
  lineChart(document.getElementById("chart-health"), d.health.map(r => ({ x: r.t, m: r.mae_model, p: r.mae_persistence })), {
    series: [{ key: "m", label: "Modèle", color: "--series-1" }, { key: "p", label: "Persistance", color: "--series-2" }],
    xLabel: "Échéance (New York)", yFormat: v => fmt.format(Math.round(v * 100) / 100), xFormat: (v, long) => long ? dayHm(v) : hm(v),
    empty: "Les premières vérifications arrivent 30 min après les premières prédictions.",
  });
}

// ------------------------------------------------------------------ onglet analyse
async function loadAnalyse() {
  const [a, models] = await Promise.all([getJSON("/api/analytics"), getJSON("/api/models")]);
  const k = document.getElementById("kpis-analyse"); k.replaceChildren();
  if (a.trips_total) {
    k.appendChild(kpi("Trajets analysés", fmt.format(a.trips_total), `${a.days} jours, septembre 2026`));
    const peak = Math.max(...a.hourly.semaine), h = a.hourly.semaine.indexOf(peak);
    k.appendChild(kpi("Pointe en semaine", `${h} h`, `${fmt.format(peak)} départs en moyenne`));
    if (a.rain.length > 2) {
      const drop = Math.round((1 - a.rain[2].departs / a.rain[0].departs) * 100);
      k.appendChild(kpi("Effet d'une forte pluie", `−${drop} %`, "de départs par station et par heure", "crit"));
    }
  }
  const hours = [...Array(24).keys()].map(h => ({ x: `${h} h`, semaine: a.hourly?.semaine?.[h], weekend: a.hourly?.weekend?.[h] }));
  lineChart(document.getElementById("chart-hourly"), a.hourly ? hours : [], {
    series: [{ key: "semaine", label: "Semaine", color: "--series-1" }, { key: "weekend", label: "Week-end", color: "--series-2" }],
    xLabel: "Heure", yFormat: v => fmt.format(Math.round(v)),
  });
  barChart(document.getElementById("chart-rain"), (a.rain || []).map(r => ({ x: RAIN[r.classe], v: r.departs })),
           { label: "Départs / station / heure", yFormat: v => fmt.format(Math.round(v * 100) / 100) });

  // modèles : tableau score modèle vs baselines
  const box = document.getElementById("models"); box.replaceChildren();
  if (!models.length) { box.appendChild(node("p", "empty", "MLflow n'est pas joignable : lancez le profil ml.")); }
  else {
    const t = node("table"); const head = node("tr");
    ["Prédiction", "Mesure", "Modèle", "Baseline", ""].forEach((h, i) => head.appendChild(node("th", i > 1 ? "n" : null, h)));
    t.appendChild(head);
    for (const m of models) {
      const lower = m.metric === "rmse";
      for (const [b, v] of Object.entries(m.baselines)) {
        if (v == null) continue;
        // comparaison sur les valeurs AFFICHÉES (3 décimales) : 0,811 contre 0,811 = égalité, pas une victoire
        const r3 = x => Math.round(x * 1000) / 1000, tie = r3(m.model) === r3(v);
        const win = !tie && (lower ? m.model < v : m.model > v);
        const r = node("tr");
        r.appendChild(node("td", null, b === Object.keys(m.baselines)[0] ? `${m.label} (v${m.version}, ${m.algo})` : ""));
        r.appendChild(node("td", null, `${m.metric.toUpperCase()} vs ${BASE[b]}`));
        r.appendChild(node("td", "n" + (win ? " win" : ""), fmt.format(Math.round(m.model * 1000) / 1000)));
        r.appendChild(node("td", "n", fmt.format(Math.round(v * 1000) / 1000)));
        r.appendChild(node("td", "n verdict " + (tie ? "" : win ? "good-text" : "crit-text"), tie ? "= égal" : win ? "✓ mieux" : "✗ moins bien"));
        t.appendChild(r);
      }
    }
    box.appendChild(t);
    box.appendChild(node("p", "note", "RMSE : erreur moyenne (plus bas = mieux). F1 : qualité de détection (plus haut = mieux)."));
  }

  const per = document.getElementById("periods"); per.replaceChildren();
  if (!a.periods?.length) { per.appendChild(node("p", "empty", "Lancer spark/gold/cube.py pour remplir le cube.")); return; }
  const t = node("table"); const h = node("tr");
  ["Moment", "% vides", "% pleines", "Quarts d'heure"].forEach((x, i) => h.appendChild(node("th", i ? "n" : null, x)));
  t.appendChild(h);
  for (const p of a.periods) {
    const r = node("tr");
    r.appendChild(node("td", null, PERIOD[p.period] || p.period));
    r.appendChild(node("td", "n", pct(p.pct_vide))); r.appendChild(node("td", "n", pct(p.pct_pleine)));
    r.appendChild(node("td", "n", fmt.format(p.nb_quarts_heure))); t.appendChild(r);
  }
  per.appendChild(t);
}

// ------------------------------------------------------------------ lakehouse
const OPS = { "STREAMING UPDATE": "ajout en flux", MERGE: "fusion (MERGE)", WRITE: "réécriture", DELETE: "suppression",
              OPTIMIZE: "compactage (OPTIMIZE)", VACUUM: "nettoyage (VACUUM)", "VACUUM END": "nettoyage (VACUUM)",
              "VACUUM START": "nettoyage (VACUUM)", UPDATE: "mise à jour", "CREATE TABLE": "création" };
const localTime = iso => iso ? new Date(iso + "Z").toLocaleString("fr-FR", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" }) : "–";
const bigNum = n => n == null ? "–" : n >= 1e6 ? `${fmt.format(Math.round(n / 1e5) / 10)} M` : fmt.format(n);

async function loadLakehouse() {
  const box = document.getElementById("lh-layers");
  if (!box.children.length) box.appendChild(node("p", "empty", "Lecture du lakehouse…"));
  let layers;
  try { layers = await getJSON("/api/lakehouse"); }
  catch (e) { box.replaceChildren(node("p", "empty", "MinIO n'est pas joignable.")); return; }
  box.replaceChildren();
  for (const L of layers) {
    const card = node("article", "card lh-layer");
    const head = node("div", "card-head"); const h = node("h2");
    h.appendChild(node("span", "lh-badge " + L.layer, L.label)); head.appendChild(h);
    head.appendChild(node("span", "sub", `${L.tables.length} tables`)); card.appendChild(head);
    const size = L.tables.reduce((a, t) => a + (t.size_mb || 0), 0);
    card.appendChild(node("p", "lh-total", `${L.description} · ${fmt.format(Math.round(size))} Mo`));
    for (const t of L.tables) {
      const row = node("div", "lh-table"); row.tabIndex = 0; row.dataset.key = `${t.layer}/${t.name}`;
      row.appendChild(node("span", "nm", t.name));
      row.appendChild(node("span", "rows", t.error ? "illisible" : `${bigNum(t.rows)} lignes`));
      row.appendChild(node("span", "meta", t.error ? t.error :
        `${t.size_mb < 0.1 ? "< 0,1" : fmt.format(t.size_mb)} Mo · ${t.files} fichiers · ${OPS[t.operation] || t.operation} le ${localTime(t.updated_utc)}`));
      const open = () => showTable(t.layer, t.name);
      row.addEventListener("click", open);
      row.addEventListener("keydown", e => { if (e.key === "Enter") open(); });
      card.appendChild(row);
    }
    box.appendChild(card);
  }
  const sel = state.lhSel && box.querySelector(`[data-key="${state.lhSel}"]`);
  if (sel) sel.classList.add("on");
}

function simpleTable(cols, rows) {
  const t = node("table"); const h = node("tr");
  cols.forEach(c => h.appendChild(node("th", null, c))); t.appendChild(h);
  rows.forEach(r => { const tr = node("tr"); r.forEach(v => tr.appendChild(node("td", null, v == null ? "∅" : typeof v === "object" ? JSON.stringify(v) : String(v)))); t.appendChild(tr); });
  return t;
}

async function showTable(layer, name) {
  state.lhSel = `${layer}/${name}`;
  document.querySelectorAll(".lh-table").forEach(x => x.classList.toggle("on", x.dataset.key === state.lhSel));
  const card = document.getElementById("lh-detail"); card.hidden = false;
  document.getElementById("lh-title").textContent = `${layer}/${name}`;
  document.getElementById("lh-sub").textContent = "chargement…";
  let d;
  try { d = await getJSON(`/api/lakehouse/${layer}/${name}`); }
  catch (e) { document.getElementById("lh-sub").textContent = "lecture impossible"; return; }
  document.getElementById("lh-sub").textContent = `${d.schema.length} colonnes · s3://lakehouse/${layer}/${name}`;
  document.getElementById("lh-schema").replaceChildren(simpleTable(["Colonne", "Type"], d.schema.map(c => [c.name, c.type])));
  document.getElementById("lh-history").replaceChildren(simpleTable(["Version", "Opération", "Quand"],
    d.history.map(x => [x.version, OPS[x.operation] || x.operation, localTime(x.timestamp_utc)])));
  const cols = d.schema.map(c => c.name);
  document.getElementById("lh-sample").replaceChildren(d.sample.length ? simpleTable(cols, d.sample.map(r => cols.map(c => r[c])))
    : node("p", "empty", "Table vide."));
  card.scrollIntoView({ behavior: "smooth", block: "start" });
}

// ------------------------------------------------------------------ chargement et interactions
async function refresh() {
  const main = document.getElementById("tab-live");
  main.classList.add("loading");
  try {
    const live = await getJSON("/api/live");
    const up = document.getElementById("updated"), pulse = document.getElementById("pulse");
    if (!live.ready) { up.textContent = "En attente des premières prédictions…"; return; }
    state.live = live;
    const age = (Date.now() - new Date(live.updated_utc + "Z")) / 60000;
    pulse.classList.toggle("on", age < 20);
    up.textContent = `Mesures de ${hm(live.updated_local)} (New York) · modèles ${live.model_versions}`;
    document.getElementById("horizon").textContent = `Prédictions pour ${hm(live.target_local)} à New York`;
    const sel = document.getElementById("f-zone");
    if (sel.options.length === 1) for (const r of live.regions) sel.appendChild(new Option(`${r.zone} (${r.stations})`, r.zone));
    renderKpis(); renderMap(); renderTop();
    await loadTimeline();
  } catch (e) {
    document.getElementById("updated").textContent = "Données indisponibles — nouvel essai dans 60 s";
    console.error(e);
  } finally { main.classList.remove("loading"); }
}

document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => {
  document.querySelectorAll(".tabs button").forEach(x => x.setAttribute("aria-selected", x === b));
  document.getElementById("tab-live").hidden = b.dataset.tab !== "live";
  document.getElementById("tab-analyse").hidden = b.dataset.tab !== "analyse";
  document.getElementById("tab-lakehouse").hidden = b.dataset.tab !== "lakehouse";
  if (b.dataset.tab === "analyse") loadAnalyse();
  else if (b.dataset.tab === "lakehouse") loadLakehouse();
  else { state.map.invalidateSize(); loadTimeline(); }
}));
document.getElementById("f-zone").addEventListener("change", e => { state.zone = e.target.value; renderKpis(); renderMap(); renderTop(); });
document.querySelectorAll(".seg button").forEach(b => b.addEventListener("click", () => {
  document.querySelectorAll(".seg button").forEach(x => x.classList.toggle("on", x === b));
  state.show = b.dataset.show; renderMap();
}));
document.getElementById("theme").addEventListener("click", () => {
  const root = document.documentElement;
  const dark = root.dataset.theme ? root.dataset.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  root.dataset.theme = dark ? "light" : "dark";
  setTiles(); if (state.live) { renderMap(); loadTimeline(); }
  if (!document.getElementById("tab-analyse").hidden) loadAnalyse();
});
window.addEventListener("resize", () => { clearTimeout(window._rs); window._rs = setTimeout(() => state.live && loadTimeline(), 200); });

// liens directs : /#analyse ouvre l'onglet Analyse, /?theme=dark force le mode sombre
const qs = new URLSearchParams(location.search);
if (qs.get("theme")) document.documentElement.dataset.theme = qs.get("theme");
initMap();
refresh();
if (location.hash === "#analyse") document.querySelector('.tabs button[data-tab="analyse"]').click();
if (location.hash === "#lakehouse") document.querySelector('.tabs button[data-tab="lakehouse"]').click();
setInterval(() => { refresh(); if (!document.getElementById("tab-lakehouse").hidden) loadLakehouse(); }, 60000);
