"use strict";

const byId = id => document.getElementById(id);
const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const memoryNumber = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });
const pageMiB = pages => memoryNumber.format(pages * 4096 / 1048576) + " MiB";
const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 1 });
const rate = bytes => bytes == null ? "—" : number.format(bytes / 1048576) + " MiB/s";
const online = peer => peer.generation != null;
const exportLabels = {
  local_slots: "Local slots", local_reads: "Local reads", local_writes: "Local writes",
  remote_reads: "Remote reads", remote_writes: "Remote writes", shadow_reads: "Backup reads",
  shadow_only_writes: "Backup-only writes", io_errors: "I/O errors"
};

let snapshot;
let paused = false;
let refreshing = false;
let timer;

function renderPeers(peers) {
  const filter = byId("filter").value;
  const selected = peers.filter(peer => filter === "all" || online(peer) === (filter === "online"));
  byId("peer-table").hidden = selected.length === 0;
  byId("peer-empty").hidden = selected.length > 0;
  byId("peer-empty").textContent = peers.length ? "No peers match this filter." : "No peers configured.";
  const rows = selected.map(peer => {
    const row = document.createElement("tr");
    const node = row.insertCell();
    node.textContent = peer.name;
    if (peer.endpoint) {
      const endpoint = document.createElement("div");
      endpoint.className = "detail";
      endpoint.textContent = peer.endpoint;
      node.append(endpoint);
    }
    const state = row.insertCell();
    state.textContent = online(peer) ? "Online" : "Offline";
    state.className = online(peer) ? "up" : "down";
    const values = [
      peer.rtt_us == null ? "—" : number.format(peer.rtt_us / 1000) + " ms",
      rate(peer.upload_bytes_per_sec),
      rate(peer.download_bytes_per_sec),
      peer.capacity ? pageMiB(peer.capacity.free_pages) : "—",
      number.format(peer.errors)
    ];
    for (const value of values) row.insertCell().textContent = value;
    if (peer.last_error) {
      const error = document.createElement("div");
      error.className = "detail";
      error.textContent = peer.last_error;
      row.lastElementChild.append(error);
    }
    return row;
  });
  byId("peer-rows").replaceChildren(...rows);
}

function render(status) {
  const { total_pages: total, free_pages: free } = status.provider;
  byId("node").textContent = status.node;
  byId("memory").textContent = pageMiB(free);
  const used = total ? (total - free) / total : 0;
  byId("memory-used").value = used;
  byId("memory-usage").textContent = total ? percent.format(used) + " used" : "No RAM reserved";
  byId("memory-detail").textContent = "Free of " + pageMiB(total) + " reserved";
  byId("online").textContent = status.peers.filter(online).length;
  byId("peer-detail").textContent = "Of " + status.peers.length + " configured";
  byId("listen").textContent = status.listen;
  byId("updated").textContent = "Last update " + new Date().toLocaleTimeString();
  renderPeers(status.peers);

  const metrics = byId("export-metrics");
  byId("export-empty").hidden = Boolean(status.export);
  byId("export-empty").textContent = "No active NBD export.";
  metrics.hidden = !status.export;
  metrics.replaceChildren(...Object.entries(status.export || {}).map(([key, value]) => {
    const tile = document.createElement("div");
    const label = document.createElement("dt");
    const count = document.createElement("dd");
    label.textContent = exportLabels[key] || key;
    count.textContent = number.format(value);
    tile.append(label, count);
    return tile;
  }));
}

function showConnection(label, live) {
  const badge = byId("connection");
  if (badge.textContent !== label) badge.textContent = label;
  badge.dataset.live = live;
}

async function refresh() {
  if (refreshing) return;
  clearTimeout(timer);
  refreshing = true;
  byId("refresh").disabled = true;
  try {
    const response = await fetch("api/status", { cache: "no-store" });
    if (!response.ok) throw new Error("Status unavailable");
    snapshot = await response.json();
    render(snapshot);
    showConnection("Node connected", true);
  } catch {
    showConnection(snapshot ? "Disconnected · showing last update" : "Node unavailable", false);
  } finally {
    refreshing = false;
    byId("refresh").disabled = false;
    if (!paused) timer = setTimeout(refresh, 2000);
  }
}

byId("refresh").addEventListener("click", refresh);
byId("pause").addEventListener("click", () => {
  paused = !paused;
  byId("pause").setAttribute("aria-pressed", String(paused));
  byId("pause").textContent = paused ? "Resume auto-refresh" : "Pause auto-refresh";
  if (paused) clearTimeout(timer);
  else refresh();
});
byId("filter").addEventListener("change", () => snapshot && renderPeers(snapshot.peers));
function updateNav() {
  for (const link of document.querySelectorAll("nav a")) {
    if (link.hash === (location.hash || "#overview")) link.setAttribute("aria-current", "location");
    else link.removeAttribute("aria-current");
  }
}
const paletteKey = "dmf.dashboard.palette";
const paletteOptions = byId("palette-options");
const paletteInputs = Array.from(paletteOptions.querySelectorAll("input"));

function applyPalette(input) {
  document.documentElement.dataset.palette = input.value;
  byId("palette-name").textContent = input.labels[0].textContent.trim();
  input.checked = true;
}

let savedPalette;
try {
  savedPalette = localStorage.getItem(paletteKey);
} catch {
  // Keep the chooser usable when browser storage is unavailable.
}
applyPalette(paletteInputs.find(input => input.value === savedPalette) || paletteInputs[0]);
paletteOptions.addEventListener("change", event => {
  const input = event.target;
  if (!paletteInputs.includes(input)) return;
  applyPalette(input);
  try {
    localStorage.setItem(paletteKey, input.value);
  } catch {
    // The selection still applies to this page.
  }
});
byId("palettes").addEventListener("click", () => byId("appearance").showModal());

window.addEventListener("hashchange", updateNav);
updateNav();
refresh();
