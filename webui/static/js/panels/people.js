"use strict";

// "Who counts for what" on People and viewing log. GET /api/people:
//   {"recording": true | false,                             somebody's history is recorded
//    "playing_now": n,                                      plays that are being recorded
//    "people": {id: {"plays", "last_play": time | null}},   id in lower case, without dashes
//    "trakt": null | {"person": id, "plays", "bulk", "from", "to", "read_at": time | null},
//                                                           bulk = marked in one go, so their date means nothing
//    "job": the state of the copy, see webui/jobs.py; its result is {"new", "gone"} or null = nothing was changed}
// POST /api/people/trakt copies Trakt's history again and answers the same.
//
// The three ticks of a person stand for three settings. They fill in the fields
// under Advanced and nothing else; the names come from /api/lookup/people. The
// table is built anew only when other people are in it.
(() => {
  const { h, plural } = App;
  const UNLOCK = "JELLYFIN_USER_IDS", HEARTS = "FAVORITES_JELLYFIN_USER_IDS", HISTORY = "HISTORY_USERS", OWNER = "AI_PROFILE_JELLYFIN_USER";
  const TICKS = { [UNLOCK]: "Watching unlocks seasons", [HEARTS]: "Hearts keep titles", [HISTORY]: "History counts for the picks" };

  let p = null, ui = null;
  let accounts = [];      // [{value, label}] from Jellyfin
  let fault = null;       // why they can't be read, "" = they are here, null = not known yet
  let refused = false;    // somebody tried to take off the last heart
  let copying = false;    // a copy ran while this page was open, so its end is news
  let failed = "";        // why it could not even start

  // ── Who is who ────────────────────────────────────────────────────────────
  // An ID may be saved with dashes or in capitals. It stays as it was saved.
  const plain = (text) => String(text).trim().toLowerCase().replace(/-/g, "");
  const split = (text) => text.split(",").map((part) => part.trim()).filter(Boolean);
  const has = (ids, key) => ids.some((id) => plain(id) === key);
  const same = (one, other) => one.every((id) => has(other, plain(id))) && other.every((id) => has(one, plain(id)));

  /** Who counts, with changes that are not saved yet. No hearts of their own means the people of the first column. */
  function chosen(setting) {
    const ids = split(App.effective(setting));
    return setting === HEARTS && !ids.length ? chosen(UNLOCK) : ids;
  }

  const nameOf = (key) => (accounts.find((one) => plain(one.value) === key) || {}).label;
  /** The account behind "Whose Trakt account this is", which may be a name. */
  function owner() {
    const wanted = plain(App.savedValue(OWNER));
    const found = accounts.find((one) => plain(one.value) === wanted) || accounts.find((one) => plain(one.label) === wanted);
    return found && { key: plain(found.value), name: found.label };
  }

  /** Every account, then whoever is only in a setting or in the log. {key: {id, name}} */
  function everybody() {
    const people = new Map(accounts.map((one) => [plain(one.value), { id: one.value, name: one.label }]));
    const saved = Object.keys(TICKS).flatMap((setting) => split(App.savedValue(setting)).concat(split(App.effective(setting))));
    for (const id of saved.concat(Object.keys(p.data.people))) {
      const key = plain(id);
      if (!key || people.has(key)) continue;
      people.set(key, { id, name: /^[0-9a-f]{32}$/.test(key) ? `Unknown person (…${key.slice(-6)})` : `${id} (not an ID, so it does nothing)` });
    }
    return people;
  }

  // ── The ticks ─────────────────────────────────────────────────────────────
  function tick(setting, key, id, on) {
    let next = chosen(setting).filter((one) => plain(one) !== key);
    if (on) next.push(id);
    refused = false;
    if (setting === HEARTS) {
      const first = chosen(UNLOCK);
      if (!next.length && first.length) {   // an empty list would mean: everybody of the first column
        refused = true;
        p.repaint();
        return;
      }
      if (!split(App.field(HEARTS).value).length && same(next, first)) next = [];   // as it was
    }
    App.fill({ [setting]: next.join(",") });   // paints this panel too
  }

  function box(setting, key, person) {
    const input = h("input", { type: "checkbox", id: `people-${setting}-${encodeURIComponent(key)}`,
      onchange: () => tick(setting, key, person.id, input.checked) });
    return { input, el: h("label", { class: "people-tick", htmlFor: input.id }, input, h("span", { class: "sr-only" }, `${person.name}: ${TICKS[setting]}`)) };
  }

  let drawn = "";
  function syncTable() {
    const people = everybody(), look = JSON.stringify([...people].map(([key, person]) => [key, person.name]));
    if (look !== drawn) {
      drawn = look;
      ui.rows = [...people].map(([key, person]) => ({ key, plays: h("span"), last: h("span"),
        name: person.name, boxes: Object.keys(TICKS).map((setting) => ({ setting, ...box(setting, key, person) })) }));
      const kept = App.swap(ui.table, [App.table(["Person", ...Object.values(TICKS), "Recorded plays", "Last one"],
        ui.rows.map((row) => [h("strong", {}, row.name), ...row.boxes.map((one) => one.el), row.plays, row.last]),
        "The people of Jellyfin and what their watching counts for")]);
      if (!kept) App.$("panel-people-title").focus({ preventScroll: true });
    }
    for (const row of ui.rows) {
      for (const { setting, input } of row.boxes) input.checked = has(chosen(setting), row.key);
      const { plays = 0, last_play: last } = p.data.people[row.key] || {};
      write(row.plays, plays ? count(plays) : "none");
      write(row.last, last ? App.when(last) : "–");
    }
  }

  // ── Names ─────────────────────────────────────────────────────────────────
  let turn = 0;
  async function readNames() {
    if (!p.el.isConnected) return;   // read on every page, but the names only here
    if (fault && p.data && running()) return;   // not every two seconds
    const mine = turn += 1;
    const res = await App.namesFor(App.field(UNLOCK));
    if (mine !== turn) return;
    if (res.items.length) accounts = res.items;
    fault = res.fault;
    p.repaint();
  }

  function typeInstead() {
    const advanced = App.$("advanced-people");
    if (advanced) advanced.parentNode.open = true;
    App.focusField(UNLOCK);
  }

  // ── Trakt ─────────────────────────────────────────────────────────────────
  const running = () => p.busy || p.data.job.state === "running";
  const count = (n) => n.toLocaleString("en-US");
  const day = (iso) => new Date(iso).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" });

  /** Why nothing is copied, by the saved settings. "" = nothing is in the way. */
  function inTheWay() {
    if (!App.savedValue(OWNER)) return "Choose below whose Trakt account this is and save. Then its history can be copied.";
    const who = owner(), saved = split(App.savedValue(HISTORY));
    if (saved.length && (!who || has(saved, who.key))) return "";   // an unknown owner: the server will say
    return `Trakt's history is copied as soon as ${who ? who.name : "the person behind the account"} has a saved tick under "${TICKS[HISTORY]}".`;
  }

  function copied() {
    const trakt = p.data.trakt;
    if (!trakt || !trakt.plays) return inTheWay() ? [] : ["Nothing has been copied yet. Once Trakt is connected, it comes by itself within an hour, or now with the button."];
    const span = trakt.from && trakt.to ? `, from ${day(trakt.from)} to ${day(trakt.to)}` : "";
    return [`${count(trakt.plays)} ${trakt.plays === 1 ? "play" : "plays"} of ${nameOf(plain(trakt.person)) || "an unknown person"}${span}. `
      + (trakt.read_at ? `Last read ${App.ago(trakt.read_at)}.` : "It has not been read completely yet."),
    trakt.bulk > 0 && `${count(trakt.bulk)} of them were imported or marked in one go. They count as seen, but their date means nothing.`];
  }

  function ending() {
    if (failed || !copying || running()) return failed;
    const { state, error, result } = p.data.job;
    if (state === "error") return error || "The copy did not work.";
    if (state !== "done") return "";
    if (!result) return "Nothing was changed. If you expected new plays, the container's log has the reason.";
    return `Copied: ${plural(result.new || 0, "new play", "new plays")}${result.gone ? `, and ${count(result.gone)} no longer on Trakt` : ""}.`;
  }

  async function copy() {
    if (running()) return;
    failed = "";
    copying = true;
    const res = await p.send("/api/people/trakt", {});
    if (res.ok) { p.use(res.data); return; }
    failed = App.problem(res);
    p.repaint();
  }

  // ── The panel ─────────────────────────────────────────────────────────────
  /** Only what is new, so that nothing is read out twice and marked text stays marked. */
  function write(el, text) { if (el.textContent !== text) el.textContent = text; }
  function show(el, text) { write(el, text || ""); el.hidden = !text; }

  function build() {
    const line = (kind) => h("p", { class: kind || null });
    ui = { rows: [], loading: App.busy("Loading the names…"), fault: line("msg-err"), table: h("div", { class: "people" }), nobody: line("msg-err"),
      now: line(), trakt: line(), bulk: line("muted"), blocked: line("muted"), end: line(), spinner: h("div") };
    ui.without = h("p", {}, "Without the names nobody can be ticked here. The three lists are also under Advanced, where you can type the IDs.");
    ui.noNames = h("div", {}, ui.fault, ui.without,
      h("div", { class: "actions" }, App.button("people-type", "Open Advanced", typeInstead, "small"),
        App.button("people-connections", "Open Connections", () => App.go("connections", "JELLYFIN_URL"), "small")));
    ui.refused = h("p", { class: "msg-err" }, "One heart has to stay ticked: with none, the hearts of everybody whose watching unlocks seasons would count. "
      + "Tick somebody else first. To switch hearts off, ", App.link("people-hearts-off", "open Keeping titles", () => App.go("favorites", "FAVORITES_ENABLED")), ".");
    ui.follows = h("p", { class: "muted" }, "Hearts: until you tick somebody else, the hearts of everybody whose watching unlocks seasons count.");
    ui.copy = App.button("people-copy", "", copy);
    ui.all = h("div", {}, ui.loading, ui.noNames,
      h("div", {}, ui.table, ui.refused, ui.nobody, ui.follows),
      h("h3", {}, "Viewing log"),
      h("p", {}, "Only people with a tick for their history are recorded. Ask them first: once the weekly picks are on, their history goes to the AI provider you chose."),
      ui.now,
      h("h3", {}, "Copy of the Trakt history"), ui.trakt, ui.bulk, ui.blocked, ui.spinner, ui.end, h("div", { class: "actions" }, ui.copy));
  }

  let phase = "";
  function syncJob() {
    const { phase: step, done, total } = p.data.job, wrong = failed || p.data.job.state === "error";
    const news = !running() ? "" : `${step || "Copying"}${total ? ` (${count(done || 0)} of ${count(total)})` : ""}…`;
    if (news !== phase) { phase = news; ui.spinner.replaceChildren(...(news ? [App.busy(news)] : [])); }   // not at every look: it would start anew
    if (p.data.job.state === "running") copying = true;
    show(ui.end, ending());
    ui.end.className = wrong ? "msg-err" : "msg-ok";
    write(ui.copy, running() ? "Copying…" : p.data.trakt && p.data.trakt.plays ? "Copy Trakt history again" : "Copy Trakt history now");
    ui.copy.setAttribute("aria-disabled", String(running()));   // not disabled: it would lose the focus
  }

  function update() {
    const known = accounts.length > 0, [first, bulk] = copied(), playing = p.data.playing_now;
    refused = refused && new Set(chosen(HEARTS).map(plain)).size === 1;
    ui.loading.hidden = known || fault !== null;
    if (!fault && ui.noNames.contains(document.activeElement)) App.$("panel-people-title").focus({ preventScroll: true });
    ui.noNames.hidden = !fault;
    ui.without.hidden = known;
    show(ui.fault, fault);
    ui.table.hidden = !known;
    if (known) syncTable();
    ui.refused.hidden = !refused;
    show(ui.nobody, known && !chosen(UNLOCK).length && "Nobody's watching unlocks seasons yet. Tick somebody.");
    ui.follows.hidden = !known || refused || !chosen(UNLOCK).length || split(App.effective(HEARTS)).length > 0;
    write(ui.now, !p.data.recording ? "Nobody is recorded right now." : playing ? `Recording. ${plural(playing, "play is", "plays are")} going on right now.` : "Recording. Nothing is playing right now.");
    show(ui.trakt, first);
    show(ui.bulk, bulk);
    show(ui.blocked, inTheWay());
    ui.copy.hidden = Boolean(inTheWay()) && !running();
    syncJob();
  }

  p = App.panel("people", {
    title: "Who counts for what",
    url: "/api/people",
    start: true,   // for the "!" in the menu: a new container needs somebody in the first column
    follows: true,
    attention: () => !App.savedValue(UNLOCK).trim(),
    poll: (data) => (!p.el.isConnected ? 0 : data.job.state === "running" ? 2000 : 60000),
    say: () => (!p || !p.data ? "" : refused ? "One heart has to stay ticked." : running() ? "Copying the Trakt history." : ending() || fault || ""),
    paint: () => {
      if (!ui) build();
      update();
      return [ui.all];
    },
    update,
  });

  const load = p.load, leave = p.leave;
  p.load = () => { readNames(); return load(); };
  // The next opening of the page starts without old news.
  p.leave = () => { refused = false; failed = ""; copying = false; leave(); };
})();
