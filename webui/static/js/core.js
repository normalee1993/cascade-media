"use strict";

// Cascade Media settings page: the shared part. Loaded first; js/main.js is last.
// Every file adds to the one global `App`. No build step, no framework.
// All page content is built with App.h() / App.s() and set as text, never as
// markup, so nothing a setting or a title contains can be interpreted as HTML.
//
// WHAT A PANEL FILE MAY RELY ON
//
//  Building    App.h(tag, attrs, ...children)    an HTML element; onclick: fn, class: "..."
//              App.s(tag, attrs, ...children)    an SVG element; sizes as attributes, never "style"
//              App.$(id)                         document.getElementById
//              App.swap(host, nodes)             replace the content, keep the focus by id
//              App.button(id, text, fn, kind)    kind: "", "primary", "small"
//              App.link(id, text, fn)            a button that looks like a link
//              App.pill(kind, text)              shape + word; kind: live, dry, off, ok, wait, bad
//              App.modePill(mode)                "on", "dry-run", "off" -> Live, Dry run, Off
//              App.table(columns, rows, caption) turns into cards on a phone
//              App.busy(text)                    spinner with a text
//              App.plural(n, one, many)          "1 title", "4 titles"
//  Times       App.when(iso)  "today, 14:20"     App.ago(iso)  "4 minutes ago"
//              App.duration(seconds)  "3 minutes"
//  Server      App.api(path[, body])             GET, or POST with a body. Never throws:
//                                                {ok, status, data}, status 0 = no answer
//              App.problem(res)                  the text for an answer that is not ok
//  Settings    App.state.config                  the last answer of /api/config
//              App.field(key)                    one setting, App.allFields() all of them
//              App.savedValue(key)               its saved value, or its default
//              App.effective(key)                the same, with changes that are not saved yet
//              App.fill({KEY: value})            put values into fields, not saved yet
//              App.namesFor(field)               Promise of {items: [{value, label}], fault}, see js/fields.js
//              App.feature(id)                   one entry of config.features
//              App.go(section, key)              open a page, and focus a setting on it
//              App.restart(), App.save()
//  Dialog      App.ask({title, body, ok, cancel}) -> Promise of true or false
//              App.show(title, ...nodes)         only a Close button
//              App.trouble(error[, file])        the line for a fault in the page itself
//
//  App.panel(id, {...}) registers a panel. webui/schema.py puts it on a page by its id.
//      title    heading
//      url      GET address of its data
//      paint    (p) => [nodes] from p.data
//      update   (p) => optional: called instead of paint once it is painted; return
//               false when a full repaint is needed after all
//      head     (p) => optional: right side of the heading; p.data may be null
//      foot     (p) => optional: nodes below the content in every state
//      poll     (data) => optional: ms until the next read, 0 = none
//      attention (data) => optional: true puts a "!" beside the page in the menu
//      say      (p) => optional: one line for screen readers, read out when it changes
//      follows  true = also painted again when a setting on the page is changed
//      start    true = also read when the page opens, and polled on every page
//  A panel p has: p.id, p.data, p.error, p.busy, p.repaint(), p.load(), p.use(data) and
//  p.send(path, body), a POST that sets p.busy and answers like App.api().
//  Every button in a panel needs an id, or it loses the focus on a repaint.
//
//  Ids on the page  #section-title #section-intro #search #trouble #flash #notices #strip
//      #fields #nav #nav-select #savebar #savebar-text #btn-save #btn-discard #btn-test
//      #btn-restart #dialog #dialog-title #dialog-body #dialog-actions #tmdb-logo #version
//      f-<KEY> the control of a setting (f-<KEY>-<value> for each choice of a mode),
//      row-<KEY> d-<KEY> e-<KEY> its row, help and error, panel-<id> a panel,
//      nav-<section> a menu entry
//  Classes for panels  .card .panel .panel-head .panel-body .panel-foot .pill .strip .log
//      (.log.dry dashed) .hold .numbers .muted .msg-ok .msg-err .actions .btn .link .chips
//      .chip .command table.stack .sr-only .trakt-code
//
//  Adding a file: the <script> tag in index.html and JS_FILES in webui/server.py.

const App = (() => {
  const $ = (id) => document.getElementById(id);

  // ── Elements ──────────────────────────────────────────────────────────────
  function add(el, children) {
    for (const child of children.flat(Infinity)) {
      if (child == null || child === false) continue;
      el.append(child.nodeType ? child : document.createTextNode(String(child)));
    }
    return el;
  }

  function h(tag, attrs, ...children) {
    const el = document.createElement(tag);
    for (const [name, value] of Object.entries(attrs || {})) {
      if (value === false || value == null) continue;
      if (name === "class") el.className = value;
      else if (name.startsWith("on")) el.addEventListener(name.slice(2), value);
      else if (name in el && name !== "list") el[name] = value;
      else el.setAttribute(name, value === true ? "" : value);
    }
    return add(el, children);
  }

  function s(tag, attrs, ...children) {
    const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [name, value] of Object.entries(attrs || {})) {
      if (value === false || value == null) continue;
      if (name.startsWith("on")) el.addEventListener(name.slice(2), value);
      else el.setAttribute(name, value === true ? "" : String(value));
    }
    return add(el, children);
  }

  /** Replace what is in `host`. If the focus was inside, it goes to the element
   *  with the same id; false means that there is none any more. */
  function swap(host, nodes) {
    const active = document.activeElement;
    const inside = Boolean(active) && active !== document.body && active !== host && host.contains(active);
    host.replaceChildren();
    add(host, nodes);
    if (!inside) return true;
    const again = active.id && $(active.id);
    if (!again) return false;
    again.focus({ preventScroll: true });
    return true;
  }

  const button = (id, text, fn, kind) => h("button", { type: "button", id, class: "btn" + (kind ? " " + kind : ""), onclick: fn }, text);
  const link = (id, text, fn) => h("button", { type: "button", id, class: "link", onclick: fn }, text);
  const busy = (text) => h("div", { class: "busy" }, h("span", { class: "spinner" }), text);
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;

  // A pill always has a shape and a word: green and orange alone look the same to
  // many people. A dashed ring is the sign for "has not really happened".
  const SHAPES = {
    live: () => s("circle", { cx: 6, cy: 6, r: 4.5, fill: "currentColor" }),
    ok: () => s("path", { d: "M2 6.5 5 9.5 10 3", fill: "none", stroke: "currentColor", "stroke-width": 2 }),
    dry: () => s("circle", { cx: 6, cy: 6, r: 4.5, fill: "none", stroke: "currentColor", "stroke-width": 1.6, "stroke-dasharray": "2.4 2.3" }),
    wait: () => s("circle", { cx: 6, cy: 6, r: 4.5, fill: "none", stroke: "currentColor", "stroke-width": 1.8 }),
    off: () => s("path", { d: "M2 6H10", fill: "none", stroke: "currentColor", "stroke-width": 2 }),
    bad: () => s("path", { d: "M6 1.5 11 10.5H1Z", fill: "currentColor" }),
  };
  const shape = (kind) => s("svg", { class: "shape", viewBox: "0 0 12 12", width: 12, height: 12, "aria-hidden": "true" }, SHAPES[kind]());
  const pill = (kind, text) => h("span", { class: "pill " + kind }, shape(kind), text);

  const MODES = { on: ["live", "Live"], "dry-run": ["dry", "Dry run"], off: ["off", "Off"] };
  const modePill = (mode) => pill(...(MODES[mode] || ["off", "Unknown"]));

  /** columns: names. rows: lists of cells (text, an element, or a list of both).
   *  On a phone each row becomes a card, so the roles are given in full: Safari
   *  forgets them once a table is no longer laid out as one. */
  function table(columns, rows, caption) {
    return h("table", { class: "stack", role: "table" },
      h("caption", { class: "sr-only" }, caption),
      h("thead", { role: "rowgroup" }, h("tr", { role: "row" },
        columns.map((name) => h("th", { scope: "col", role: "columnheader" }, name)))),
      h("tbody", { role: "rowgroup" }, rows.map((cells) => h("tr", { role: "row" },
        cells.map((cell, i) => h("td", { role: "cell", "data-label": columns[i], class: [cell].flat().some(Boolean) ? null : "blank" },
          h("div", {}, cell)))))));
  }

  // ── Times: UTC from the server, shown in the browser's own time zone ───────
  function moment(iso) {
    const date = new Date(iso || NaN);
    return Number.isNaN(date.getTime()) ? null : date;
  }

  function when(iso) {
    const date = moment(iso);
    if (!date) return "unknown time";
    const now = new Date();
    const time = date.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
    const dayOf = (d) => Date.UTC(d.getFullYear(), d.getMonth(), d.getDate());
    const days = (dayOf(now) - dayOf(date)) / 86400000;
    if (days === 0) return "today, " + time;
    if (days === 1) return "yesterday, " + time;
    const day = { day: "numeric", month: "long" };
    if (date.getFullYear() !== now.getFullYear()) day.year = "numeric";
    return `${date.toLocaleDateString("en-GB", day)}, ${time}`;
  }

  function ago(iso) {
    const date = moment(iso);
    if (!date) return "unknown time";
    const minutes = Math.floor((Date.now() - date.getTime()) / 60000);
    if (minutes < -1 || minutes >= 1440) return when(iso);
    if (minutes < 1) return "just now";
    return minutes < 60 ? plural(minutes, "minute", "minutes") + " ago"
      : plural(Math.floor(minutes / 60), "hour", "hours") + " ago";
  }

  function duration(seconds) {
    const n = Math.max(0, Math.round(Number(seconds) || 0));
    if (n < 90) return plural(n, "second", "seconds");
    const minutes = Math.round(n / 60);
    if (minutes < 60) return plural(minutes, "minute", "minutes");
    const rest = minutes % 60;
    return plural(Math.floor(minutes / 60), "hour", "hours") + (rest ? " " + plural(rest, "minute", "minutes") : "");
  }

  // ── Server ────────────────────────────────────────────────────────────────
  async function api(path, body) {
    const options = { headers: { "X-Cascade-Request": "1" } };
    if (body !== undefined) {
      options.method = "POST";
      options.headers["Content-Type"] = "application/json";
      options.body = JSON.stringify(body);
    }
    let response;
    try { response = await fetch(path, options); }
    catch (e) { return { ok: false, status: 0, data: null }; }
    let data = null;
    try { data = await response.json(); } catch (e) { /* not JSON, or cut off */ }
    return { ok: response.ok && data !== null, status: response.status, data };
  }

  function problem(res) {
    if (res.data && (res.data.error || res.data.message)) return String(res.data.error || res.data.message);
    if (!res.status) return "The server didn't answer. It may be restarting.";
    return `This part couldn't be loaded (error ${res.status}).`;
  }

  // ── Settings ──────────────────────────────────────────────────────────────
  const state = {
    config: null,
    section: null,
    query: "",
    pending: new Map(),   // KEY -> {reset: true} | {value: "..."}
    errors: {},           // KEY -> what is wrong with it
    flash: null,          // {kind, text}: one message after an action
  };

  const allFields = () => (state.config ? state.config.sections.flatMap((section) => section.fields) : []);
  const field = (key) => allFields().find((f) => f.key === key);
  const sectionOf = (key) => state.config.sections.find((section) => section.fields.some((f) => f.key === key));
  const feature = (id) => ((state.config && state.config.features) || []).find((f) => f.id === id);

  /** What a field currently shows, with a change that is not saved yet. */
  function shownValue(f) {
    const p = state.pending.get(f.key);
    if (p && p.reset) return f.type === "secret" ? "" : (f.env_value || "");
    return p ? p.value : f.value;
  }

  const savedValue = (key) => { const f = field(key); return f ? String(f.value || f.default || "") : ""; };
  const effective = (key) => { const f = field(key); return f ? String(shownValue(f) || f.default || "") : ""; };

  // ── A fault in the page itself. The user has no browser console. ───────────
  function trouble(error, file, line) {
    let where = null;
    for (const text of [file && `${file}:${line || ""}`, error && error.stack]) {
      const found = where ? null : /\/js\/([\w/.-]+?\.js)[^:\s]*:(\d*)/.exec(String(text || ""));
      if (found) where = found[1] + (found[2] ? `, line ${found[2]}` : "");
    }
    if (!where && /-extension:/.test(`${file || ""} ${(error && error.stack) || ""}`)) return;  // not this page
    const box = $("trouble");
    box.textContent = `This page ran into a problem${where ? ` (${where})` : ""}. Your settings and downloads `
      + "are not affected. Reload the page to try again. A screenshot of this line helps.";
    box.hidden = false;
  }
  window.addEventListener("error", (e) => trouble(e.error, e.filename, e.lineno));
  window.addEventListener("unhandledrejection", (e) => trouble(e.reason));

  // ── Panels ────────────────────────────────────────────────────────────────
  const panels = new Map();
  let shown = [];   // ids on the open page

  function panel(id, def) {
    const side = h("div", { class: "panel-side" });   // right side of the heading
    const body = h("div", { class: "panel-body" });
    const foot = h("div", { class: "panel-foot" });
    const spoken = h("p", { class: "sr-only", role: "status" });
    const title = h("h2", { id: `panel-${id}-title`, tabIndex: -1 }, def.title);   // stays in place, it may hold the focus
    const el = h("section", { class: "card panel", id: "panel-" + id, "aria-labelledby": `panel-${id}-title` },
      h("div", { class: "panel-head" }, title, side), body, foot, spoken);
    const p = { id, def, el, data: null, error: "", busy: false };
    let seq = 0, timer = null, painted = false;

    const wanted = () => def.start || shown.includes(id);

    function schedule() {
      clearTimeout(timer);
      const wait = p.data && def.poll && wanted() ? def.poll(p.data) : 0;
      if (wait > 0) timer = setTimeout(p.load, wait);
    }

    function content() {
      const nodes = p.data ? [def.paint(p)] : p.error ? [] : [busy("Loading…")];
      if (p.error) {
        nodes.push(h("div", { class: "panel-error" }, h("p", { class: "msg-err" }, p.error,
          p.data ? " What you see here is older." : ""), button(`panel-${id}-again`, "Try again", again)));
      }
      return nodes;
    }

    function again() {
      p.error = "";
      p.repaint();
      p.load();
    }

    p.repaint = () => {
      try {
        swap(side, [def.head && def.head(p)]);
        swap(foot, [def.foot && def.foot(p)]);
        foot.hidden = !def.foot;
        if (!(painted && p.data && !p.error && def.update && def.update(p) !== false)) {
          const kept = swap(body, content());
          painted = Boolean(p.data) && !p.error;
          if (!kept) title.focus({ preventScroll: true });
        }
        const line = def.say ? def.say(p) || "" : "";
        if (spoken.textContent !== line) spoken.textContent = line;
      } catch (e) {   // one broken panel must not take the settings with it
        painted = false;
        body.replaceChildren(h("p", { class: "msg-err" }, "This part can't be shown."));
        trouble(e);
      }
    };

    p.use = (data) => {      // an answer that is newer than any request still on its way
      seq += 1;
      p.data = data;
      p.error = "";
      p.repaint();
      App.renderMenu();
      schedule();
    };

    p.load = async () => {
      clearTimeout(timer);
      const mine = seq += 1;
      const res = await api(def.url);
      if (mine !== seq) return;   // something newer has been asked or shown since
      if (res.ok) { p.use(res.data); return; }
      p.error = problem(res);
      p.repaint();
      schedule();
    };

    p.send = async (path, body) => {
      p.busy = true;
      p.repaint();
      const res = await api(path, body || {});
      p.busy = false;
      return res;
    };

    p.leave = () => { if (!def.start) { clearTimeout(timer); seq += 1; } };
    panels.set(id, p);
    p.repaint();
    return p;
  }

  /** The panels of the open page: new ones are read, others stop asking. */
  function showPanels(ids) {
    const before = shown;
    shown = ids;
    for (const id of before) if (!ids.includes(id)) panels.get(id).leave();
    for (const id of ids) if (!before.includes(id)) panels.get(id).load();
  }

  /** A setting was changed: panels that show what the settings mean. */
  function followPanels() {
    for (const id of shown) if (panels.get(id).def.follows) panels.get(id).repaint();
  }

  /** After a save or a restart: everything on the page, and what is always read. */
  function reloadPanels() {
    for (const [id, p] of panels) if (p.def.start || shown.includes(id)) p.load();
  }

  /** At the start: what is read on every page, unless the open page reads it already. */
  function startPanels() {
    for (const [id, p] of panels) if (p.def.start && !shown.includes(id)) p.load();
  }

  return {
    $, h, s, swap, button, link, busy, plural, shape, pill, modePill, MODES, table, when, ago, duration, api, problem,
    state, allFields, field, sectionOf, feature, shownValue, savedValue, effective, trouble, panel, panels, showPanels, followPanels, reloadPanels, startPanels,
    renderMenu() {},   // js/page.js
  };
})();
