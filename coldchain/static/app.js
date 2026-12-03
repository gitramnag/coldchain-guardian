"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

function inr(v) {
  v = Number(v) || 0;
  if (v >= 1e7) return "₹" + (v / 1e7).toFixed(1) + " Cr";
  if (v >= 1e5) return "₹" + (v / 1e5).toFixed(1) + " L";
  return "₹" + Math.round(v).toLocaleString("en-IN");
}

function pillClass(decision) {
  const d = String(decision || "").toUpperCase();
  return d.startsWith("DIVERT") ? "DIVERT" : d.startsWith("INSPECT") ? "INSPECT" : "CONTINUE";
}

function truckCard(t) {
  const lo = Number(t.temp_min_c), hi = Number(t.temp_max_c), temp = Number(t.cargo_temp_c);
  const span = hi - lo, min = lo - span * 0.5, max = hi + span * 0.5;
  const pct = (x) => Math.max(0, Math.min(100, ((x - min) / (max - min)) * 100));
  const bad = t.cooling_fault || t.out_of_range;
  const cls = bad ? "truck bad" : t.needs_attention ? "truck attn" : "truck";
  const flags = [];
  if (t.cooling_fault) flags.push('<span class="flag bad">COOLING FAULT</span>');
  if (t.out_of_range) flags.push('<span class="flag bad">OUT OF RANGE</span>');
  if (t.door_open) flags.push('<span class="flag">DOOR OPEN</span>');
  if (t.temp_anomaly) flags.push('<span class="flag">ML ANOMALY</span>');
  if (!flags.length) flags.push('<span class="flag ok">NOMINAL</span>');
  const atHub = Number(t.km_to_hub) === 0;
  return `<div class="${cls}">
    <div class="top"><span class="id">${esc(t.truck_id)}</span><span class="route">${esc(t.origin)} → ${esc(t.destination)}</span></div>
    <div class="cargo">${esc(t.cargo_type)} · ${esc(t.customer)} · ${inr(t.cargo_value_inr)}</div>
    <div><span class="temp">${temp.toFixed(1)}°C</span><span class="range">allowed ${lo}…${hi}°C</span></div>
    <div class="bar"><b style="left:${pct(lo)}%;width:${pct(hi) - pct(lo)}%"></b><i style="left:${pct(temp)}%"></i></div>
    <div class="meta">
      <span>Compressor <b>${Number(t.compressor_amps).toFixed(1)} A</b></span>
      <span>Speed <b>${Math.round(t.speed_kph)} km/h</b></span>
      <span>To destination <b>${esc(t.eta_destination_min)} min</b></span>
      <span>${atHub ? "At" : "Hub"} <b>${esc(t.nearest_hub)}${atHub ? "" : ` · ${esc(t.eta_hub_min)} min`}</b></span>
    </div>
    <div class="flags">${flags.join("")}</div>
  </div>`;
}

function decisionItem(d) {
  const when = d.window_end_time ? new Date(d.window_end_time).toLocaleTimeString() : "";
  const customer = d.customer_message
    ? `<p><span class="lbl">Customer</span>${esc(d.customer_message)}</p>` : "";
  return `<li>
    <div class="dec"><span class="pill ${pillClass(d.decision)}">${esc(d.decision || "…")}</span>
      <span class="who">${esc(d.truck_id)}</span><span class="risk">${esc(d.cargo_type)} · risk ${esc(d.risk_level || "?")}</span>
      <time>${d.updates > 1 ? esc(d.updates) + " updates · " : ""}${esc(when)}</time></div>
    <p>${esc(d.situation)}</p>
    <p><span class="lbl">Driver</span>${esc(d.driver_instruction)}</p>
    ${customer}
    <p class="why">${esc(d.reasoning)}</p>
  </li>`;
}

async function tick() {
  try {
    const s = await (await fetch("/api/state", { cache: "no-store" })).json();
    const mode = $("mode");
    mode.textContent = s.mode === "mock" ? "OFFLINE DEMO" : s.mode === "live" ? "● LIVE" : "CONNECTING";
    mode.className = "mode " + s.mode;
    $("k-trucks").textContent = s.trucks.length;
    $("k-risk").textContent = s.trucks.filter((t) => t.needs_attention).length;
    $("k-decisions").textContent = s.total_decisions;
    $("k-saved").textContent = inr(s.saved_inr);
    $("fleet").innerHTML = s.trucks.map(truckCard).join("") || '<p class="empty">Waiting for truck_state…</p>';
    if (s.decisions.length) $("feed").innerHTML = s.decisions.slice(0, 12).map(decisionItem).join("");
  } catch (e) {
    $("mode").textContent = "OFFLINE";
  }
}
tick();
setInterval(tick, 2000);
