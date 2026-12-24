"use strict";

// Cascade Media settings page. Talks to webui/server.py's JSON API.
// All DOM is built with h() / textContent — never innerHTML — so nothing a
// setting contains can be interpreted as markup.

const $ = (id) => document.getElementById(id);

function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs || {})) {
    if (value === false || value == null) continue;
    if (name === "class") el.className = value;
    else if (name.startsWith("on")) el.addEventListener(name.slice(2), value);
    else if (name in el && name !== "list") el[name] = value;
    else el.setAttribute(name, value === true ? "" : value);
  }
  for (const child of children.flat()) {
    if (child == null || child === false) continue;
    el.append(child.nodeType ? child : document.createTextNode(String(child)));
  }
  return el;
}

const state = {
  config: null,
  section: null,
  query: "",
  pending: new Map(),   // KEY -> {reset: true} | {value: "..."}
  errors: {},
  flash: null,          // {kind, text} one-off message after an action
  trakt: null,          // /api/trakt: connection state + any sign-in code in progress
};

async function api(path, body) {
  const options = { headers: { "X-Cascade-Request": "1" } };
  if (body !== undefined) {
    options.method = "POST";
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  let data = null;
  try { data = await response.json(); } catch (e) { /* non-JSON error body */ }
  return { ok: response.ok, status: response.status, data };
}

const allFields = () => state.config.sections.flatMap((s) => s.fields);
const sectionOf = (key) => state.config.sections.find((s) => s.fields.some((f) => f.key === key));

// ── What a field currently shows ────────────────────────────────────────────
function shownValue(field) {
  const p = state.pending.get(field.key);
  if (p && p.reset) return field.type === "secret" ? "" : (field.env_value || "");
  if (p) return p.value;
  return field.value;
}

function setPending(field, value) {
  const original = field.type === "bool" ? (field.value || field.default).toLowerCase() : field.value;
  if (field.type !== "secret" && value === original) state.pending.delete(field.key);
  else if (field.type === "secret" && value === "") state.pending.delete(field.key);
  else state.pending.set(field.key, { value });
  delete state.errors[field.key];
}

// ── Chrome: nav, save bar, notices ──────────────────────────────────────────
function renderNav() {
  const nav = $("nav");
  nav.replaceChildren(...state.config.sections.map((section) => {
    const count = section.fields.filter((f) => state.pending.has(f.key)).length;
    return h("button", {
      type: "button", class: "nav-item",
      "aria-current": !state.query && section.id === state.section ? "true" : null,
      onclick: () => { state.section = section.id; state.query = ""; $("search").value = ""; render(); window.scrollTo(0, 0); },
    }, section.title,
      count ? h("span", { class: "nav-dot", title: "Unsaved changes" }, count)
        : section.id === "discovery" && traktNeedsAttention() ? h("span", { class: "nav-warn", title: "Trakt needs connecting" }, "!") : null);
  }));
}

function renderSaveBar() {
  const n = state.pending.size;
  $("savebar").hidden = n === 0;
  $("savebar-text").textContent = n === 1 ? "1 unsaved change" : `${n} unsaved changes`;
}

function renderNotice() {
  const box = $("notice");
  box.className = "notice";
  if (state.flash) {
    box.classList.add(state.flash.kind);
    box.replaceChildren(h("span", {}, state.flash.text));
    box.hidden = false;
  } else if (state.config.restart_pending) {
    box.classList.add("warn");
    box.replaceChildren(
      h("span", {}, "Some saved changes take effect after the scheduler restarts."),
      h("button", { type: "button", class: "btn small", onclick: restart }, "Restart now"));
    box.hidden = false;
  } else {
    box.hidden = true;
  }
}

// ── Field controls ──────────────────────────────────────────────────────────
function control(field, refresh) {
  const value = shownValue(field);
  const invalid = state.errors[field.key] ? " invalid" : "";
  const placeholder = field.placeholder || field.default || "";
  const id = "f-" + field.key;

  if (field.type === "bool") {
    const on = (value || field.default).toLowerCase() === "true";
    const label = h("span", { class: "state" }, on ? "On" : "Off");
    const box = h("input", {
      type: "checkbox", id, checked: on, disabled: !!field.readonly,
      onchange: () => { setPending(field, box.checked ? "true" : "false"); label.textContent = box.checked ? "On" : "Off"; refresh(); },
    });
    return h("label", { class: "switch" }, box, h("span", { class: "track" }), label);
  }

  if (field.type === "select") {
    const current = value || field.default;
    const select = h("select", { id, disabled: !!field.readonly, onchange: () => { setPending(field, select.value); refresh(); } },
      field.choices.map((c) => h("option", { value: c, selected: c === current }, c)));
    return select;
  }

  if (field.type === "secret") {
    const p = state.pending.get(field.key);
    const clearing = p && !p.reset && p.value === "";
    const input = h("input", {
      type: "password", id, class: invalid.trim(), autocomplete: "new-password", spellcheck: false,
      value: p && !p.reset ? p.value : "",
      placeholder: clearing ? "Will be cleared when you save"
        : field.is_set ? "Saved — type to replace" : "Not set",
      oninput: () => { setPending(field, input.value); refresh(); },
    });
    const show = h("button", { type: "button", class: "btn small", onclick: () => {
      input.type = input.type === "password" ? "text" : "password";
      show.textContent = input.type === "password" ? "Show" : "Hide";
    } }, "Show");
    const row = h("div", { class: "secret-row" }, input, show);
    if (field.is_set && !clearing) {
      row.append(h("button", { type: "button", class: "btn small", title: "Remove this value",
        onclick: () => { state.pending.set(field.key, { value: "" }); render(); } }, "Clear"));
    }
    return row;
  }

  let syncChips = () => {};
  const numeric = field.type === "int" || field.type === "float";
  const input = h("input", {
    type: "text", id, class: (numeric || field.type === "time" ? "num" : "") + invalid,
    value, placeholder, disabled: !!field.readonly, spellcheck: false, autocomplete: "off",
    inputMode: field.type === "int" ? "numeric" : field.type === "float" ? "decimal" : field.type === "url" ? "url" : "text",
    oninput: () => { setPending(field, input.value.trim()); syncChips(); refresh(); },
  });
  if (field.type !== "list" || !field.suggest) return input;

  // List with suggestions: chips toggle membership, typing still works.
  const parts = () => input.value.split(",").map((s) => s.trim()).filter(Boolean);
  const chips = field.suggest.map((name) => h("button", {
    type: "button", class: "chip",
    onclick: () => {
      const now = parts();
      const next = now.includes(name) ? now.filter((x) => x !== name) : now.concat(name);
      input.value = next.join(",");
      setPending(field, input.value);
      syncChips(); refresh();
    },
  }, name));
  syncChips = () => {
    const now = parts();
    chips.forEach((chip, i) => chip.setAttribute("aria-pressed", now.includes(field.suggest[i]) ? "true" : "false"));
  };
  syncChips();
  return h("div", {}, input, h("div", { class: "chips" }, chips));
}

function fieldRow(field) {
  const row = h("div", { class: "field" });
  const meta = h("div", { class: "field-meta" });

  function refresh() {
    row.classList.toggle("changed", state.pending.has(field.key));
    paintMeta();
    renderSaveBar();
    renderNav();
    const err = row.querySelector(".field-error");
    if (err && !state.errors[field.key]) err.remove();
  }

  function paintMeta() {
    const p = state.pending.get(field.key);
    const items = [];
    if (field.readonly) {
      items.push(h("span", { class: "tag" }, "Locked"));
    } else if (p) {
      items.push(h("span", { class: "tag gui" }, p.reset ? "Will revert" : "Unsaved"));
      items.push(h("button", { type: "button", class: "link",
        onclick: () => { state.pending.delete(field.key); delete state.errors[field.key]; render(); } }, "Undo"));
    } else if (field.source === "gui") {
      items.push(h("span", { class: "tag gui" }, "Set here"));
      const hasEnv = field.type === "secret" ? field.env_is_set : field.env_value != null;
      items.push(h("button", { type: "button", class: "link",
        onclick: () => { state.pending.set(field.key, { reset: true }); render(); } },
        hasEnv ? "Revert to .env value" : "Revert to default"));
    } else if (field.source === "env") {
      items.push(h("span", { class: "tag" }, "From .env"));
    } else {
      items.push(h("span", { class: "tag" }, field.default ? `Default: ${field.default}` : "Not set"));
    }
    if (field.restart && !field.readonly) items.push(h("span", { class: "tag restart", title: "Takes effect after the scheduler restarts" }, "Needs restart"));
    if (field.required && !field.is_set && !p) items.push(h("span", { class: "tag restart" }, "Required"));
    meta.replaceChildren(...items);
  }

  row.append(
    h("div", {},
      h("label", { class: "field-label", for: "f-" + field.key }, field.label),
      h("div", { class: "field-key" }, field.key),
      field.help ? h("p", { class: "field-help" }, field.help) : null),
    h("div", { class: "field-control" },
      control(field, refresh),
      meta,
      state.errors[field.key] ? h("div", { class: "field-error", role: "alert" }, state.errors[field.key]) : null));
  row.classList.toggle("changed", state.pending.has(field.key));
  paintMeta();
  return row;
}

// ── Trakt connection panel ──────────────────────────────────────────────────
// Lives at the top of the Trakt discovery section. It repaints itself from
// /api/trakt (polling while a sign-in code is waiting) without re-rendering
// the settings fields, so typing in a field is never interrupted.
const traktPanel = h("section", { class: "card trakt", "aria-live": "polite" });
let traktTimer = null;
let traktError = "";

const TRAKT_BAD = ["disconnected", "expired", "rejected", "unconfigured"];

function traktNeedsAttention() {
  if (!state.trakt || !state.config) return false;
  const enabled = allFields().find((f) => f.key === "TRAKT_DISCOVERY_ENABLED");
  const on = enabled && (enabled.value || enabled.default).toLowerCase() === "true";
  return on && (TRAKT_BAD.includes(state.trakt.state) || state.trakt.needs_reconnect) && !state.trakt.pending;
}

function paintTrakt() {
  const t = state.trakt;
  const notice = h("p", { class: "trakt-notice" }, "Cascade Media uses Trakt but is not endorsed or certified by Trakt");
  if (!t) { traktPanel.replaceChildren(h("div", { class: "trakt-head" }, h("h2", {}, "Trakt account"), h("span", { class: "pill" }, "Checking…")), notice); return; }
  const parts = [];
  const pill = (cls, text) => h("span", { class: "pill " + cls }, text);
  const head = (p) => h("div", { class: "trakt-head" }, h("h2", {}, "Trakt account"), p);
  const connectBtn = (label, primary) => h("button", { type: "button", class: "btn" + (primary ? " primary" : ""), onclick: traktConnect }, label);

  if (t.pending) {
    const mins = Math.floor(t.pending.seconds_left / 60), secs = String(t.pending.seconds_left % 60).padStart(2, "0");
    const url = t.pending.verification_url;
    const link = /^https:\/\//.test(url) ? h("a", { href: url, target: "_blank", rel: "noopener noreferrer" }, url.replace(/^https:\/\//, "")) : url;
    parts.push(head(pill("wait", "Waiting for approval")),
      h("ol", {},
        h("li", {}, "Open ", link, " on any device and sign in to Trakt."),
        h("li", {}, "Enter this code:", h("br"), h("span", { class: "trakt-code" }, t.pending.user_code)),
        h("li", {}, "Approve the request. This page updates by itself.")),
      h("p", {}, `The code expires in ${mins}:${secs}.`),
      h("div", { class: "trakt-actions" }, h("button", { type: "button", class: "btn", onclick: traktCancel }, "Cancel")));
  } else if (t.state === "unconfigured") {
    parts.push(head(pill("", "Not set up")),
      h("p", {}, "Create an app at developer.trakt.tv/apps (use urn:ietf:wg:oauth:2.0:oob as the redirect URI), then enter its client ID below and save. The client secret is needed only if your app has one. A Connect button appears here once the client ID is saved."));
  } else if (t.state === "connected") {
    const days = t.days_left, left = days >= 1 ? `${days} more day${days === 1 ? "" : "s"}` : "less than a day";
    if (t.needs_reconnect) parts.push(head(pill("bad", "Reconnect needed")),
      h("p", {}, `Trakt no longer renews this sign-in. It still works for ${left}; press Reconnect before then.`),
      h("div", { class: "trakt-actions" }, connectBtn("Reconnect Trakt", true)));
    else parts.push(head(pill("ok", "Connected")),
      h("p", {}, `The sign-in renews itself automatically. The current token is good for ${left}.`),
      h("div", { class: "trakt-actions" }, connectBtn("Reconnect", false)));
  } else {
    const text = {
      disconnected: ["Not connected", "Trakt hasn't been connected yet. Discovery can't run until it is."],
      expired: ["Sign-in expired", "The Trakt sign-in has expired and couldn't renew itself. Discovery is paused until you reconnect."],
      rejected: ["Sign-in rejected", "Trakt no longer accepts the saved sign-in (it may have been revoked on trakt.tv). Discovery is paused until you reconnect."],
    }[t.state];
    parts.push(head(pill("bad", text[0])), h("p", {}, text[1]),
      h("div", { class: "trakt-actions" }, connectBtn(t.state === "disconnected" ? "Connect Trakt" : "Reconnect Trakt", true)));
  }
  if (traktError) parts.push(h("p", { class: "msg-err", role: "alert" }, traktError));
  else if (t.result && !t.pending) parts.push(h("p", { class: t.result.ok ? "msg-ok" : "msg-err" }, t.result.message));
  traktPanel.replaceChildren(...parts, notice);
}

function traktUpdate(data) {
  state.trakt = data;
  paintTrakt();
  renderNav();
  clearTimeout(traktTimer);
  if (data && data.pending) traktTimer = setTimeout(loadTrakt, 3000);
}

async function loadTrakt() {
  try {
    const res = await api("/api/trakt");
    if (res.ok) { traktUpdate(res.data); return; }
  } catch (e) { /* server restarting: try again below */ }
  clearTimeout(traktTimer);
  if (state.trakt && state.trakt.pending) traktTimer = setTimeout(loadTrakt, 3000);
}

async function traktConnect() {
  if (state.pending.has("TRAKT_CLIENT_ID") || state.pending.has("TRAKT_CLIENT_SECRET")) {
    traktError = "Save your changes to the client ID and secret first. Connecting uses the saved values.";
    paintTrakt();
    return;
  }
  traktError = "";
  let res;
  try { res = await api("/api/trakt/connect", {}); }
  catch (e) { traktError = "Couldn't reach the server."; paintTrakt(); return; }
  if (res.data && res.data.ok === false) traktError = res.data.message;
  if (res.data && res.data.trakt) traktUpdate(res.data.trakt); else paintTrakt();
}

async function traktCancel() {
  traktError = "";
  try { const res = await api("/api/trakt/cancel", {}); if (res.data && res.data.trakt) traktUpdate(res.data.trakt); }
  catch (e) { /* leave the panel as it is */ }
}

// ── Page ────────────────────────────────────────────────────────────────────
function render() {
  renderNav();
  renderSaveBar();
  renderNotice();
  const host = $("fields");
  const q = state.query.trim().toLowerCase();

  if (q) {
    $("section-title").textContent = "Search results";
    $("section-intro").textContent = "";
    const blocks = [];
    for (const section of state.config.sections) {
      const hits = section.fields.filter((f) =>
        (f.label + " " + f.key + " " + (f.help || "")).toLowerCase().includes(q));
      if (hits.length) {
        blocks.push(h("h2", { class: "group-title" }, section.title),
                    h("div", { class: "card" }, hits.map(fieldRow)));
      }
    }
    host.replaceChildren(...(blocks.length ? blocks : [h("div", { class: "empty" }, `No settings match "${state.query.trim()}".`)]));
    return;
  }

  const section = state.config.sections.find((s) => s.id === state.section) || state.config.sections[0];
  state.section = section.id;
  $("section-title").textContent = section.title;
  $("section-intro").textContent = section.intro;
  const main = section.fields.filter((f) => !f.advanced && !f.readonly);
  const advanced = section.fields.filter((f) => f.advanced && !f.readonly);
  const locked = section.fields.filter((f) => f.readonly);
  const blocks = [h("div", { class: "card" }, main.map(fieldRow))];
  if (section.id === "discovery") { blocks.unshift(traktPanel); paintTrakt(); }
  if (advanced.length) blocks.push(h("h2", { class: "group-title" }, "Advanced"), h("div", { class: "card" }, advanced.map(fieldRow)));
  if (locked.length) blocks.push(h("h2", { class: "group-title" }, "Set by the container"), h("div", { class: "card" }, locked.map(fieldRow)));
  host.replaceChildren(...blocks);
}

async function load() {
  const res = await api("/api/config");
  if (!res.ok) {
    $("section-title").textContent = "Couldn't load settings";
    $("section-intro").textContent = `The server answered ${res.status}. Reload the page to try again.`;
    return false;
  }
  state.config = res.data;
  render();
  return true;
}

async function save() {
  const body = { set: {}, reset: [] };
  for (const [key, p] of state.pending) {
    if (p.reset) body.reset.push(key); else body.set[key] = p.value;
  }
  $("btn-save").disabled = true;
  let res;
  try { res = await api("/api/config", body); }
  catch (e) { res = { ok: false, status: 0, data: null }; }
  $("btn-save").disabled = false;

  if (res.ok) {
    state.config = res.data.config;
    loadTrakt();
    state.pending.clear();
    state.errors = {};
    state.flash = state.config.restart_pending ? null
      : { kind: "ok", text: "Saved. The new settings apply from the next poll or discovery run." };
    render();
    if (state.flash) setTimeout(() => { state.flash = null; renderNotice(); }, 6000);
    return;
  }
  if (res.data && res.data.errors) {
    state.errors = res.data.errors;
    const first = Object.keys(state.errors).find((k) => sectionOf(k));
    if (first && !state.query) state.section = sectionOf(first).id;
    const n = Object.keys(state.errors).length;
    state.flash = { kind: "err", text: `Nothing was saved: ${n === 1 ? "1 setting needs" : n + " settings need"} fixing.` };
  } else {
    state.flash = { kind: "err", text: (res.data && res.data.error) || "Couldn't reach the server. Nothing was saved." };
  }
  render();
}

// ── Modal actions ───────────────────────────────────────────────────────────
function openModal(title, ...body) {
  $("modal-title").textContent = title;
  $("modal-body").replaceChildren(...body);
  $("modal-close").hidden = false;
  $("modal").hidden = false;
}
const closeModal = () => { $("modal").hidden = true; };
const busy = (text) => h("div", { class: "busy" }, h("span", { class: "spinner" }), text);

async function testConnections() {
  const note = state.pending.size
    ? h("p", { class: "field-help" }, "This tests the saved settings. Your unsaved changes aren't included.") : null;
  openModal("Test connections", note, busy("Checking every service. This can take up to a minute…"));
  let res;
  try { res = await api("/api/validate", {}); }
  catch (e) { res = { ok: false, data: null }; }
  if (!res.ok) {
    openModal("Test connections", h("p", {}, (res.data && res.data.error) || "Couldn't run the test."));
    return;
  }
  const pre = h("pre", { class: "output" });
  for (const line of res.data.output.split("\n")) {
    const cls = line.includes("✓") ? "pass" : line.includes("✗") ? "fail" : null;
    pre.append(cls ? h("span", { class: cls }, line) : line, "\n");
  }
  openModal(res.data.ok ? "All required services are reachable" : "Some checks failed", note, pre);
}

async function restart() {
  const unsaved = state.pending.size ? " Unsaved changes on this page will be kept but not applied." : "";
  if (!window.confirm("Restart the scheduler now? A poll or discovery run in progress is stopped and picked up again on the next cycle." + unsaved)) return;
  openModal("Restarting", busy("Waiting for the scheduler to come back…"));
  $("modal-close").hidden = true;
  try { await api("/api/restart", {}); } catch (e) { /* connection may drop mid-restart */ }
  const deadline = Date.now() + 90000;
  await new Promise((r) => setTimeout(r, 2500));
  while (Date.now() < deadline) {
    try {
      const res = await api("/api/config");
      if (res.ok && res.data.uptime_seconds < 60) {
        state.config = res.data;
        closeModal();
        state.flash = { kind: "ok", text: "Scheduler restarted. All saved settings are now active." };
        loadTrakt();
        render();
        setTimeout(() => { state.flash = null; renderNotice(); }, 6000);
        return;
      }
    } catch (e) { /* still down */ }
    await new Promise((r) => setTimeout(r, 1500));
  }
  openModal("Restart is taking longer than expected",
    h("p", {}, "The scheduler hasn't answered for 90 seconds. Check the container's log in Unraid, then reload this page."));
}

// ── Wiring ──────────────────────────────────────────────────────────────────
$("btn-save").addEventListener("click", save);
$("btn-discard").addEventListener("click", () => { state.pending.clear(); state.errors = {}; state.flash = null; render(); });
$("btn-test").addEventListener("click", testConnections);
$("btn-restart").addEventListener("click", restart);
$("modal-close").addEventListener("click", closeModal);
$("search").addEventListener("input", (e) => { state.query = e.target.value; if (state.config) render(); });
document.addEventListener("keydown", (e) => { if (e.key === "Escape" && !$("modal-close").hidden) closeModal(); });
window.addEventListener("beforeunload", (e) => { if (state.pending.size) { e.preventDefault(); e.returnValue = ""; } });


load().then(loadTrakt);
