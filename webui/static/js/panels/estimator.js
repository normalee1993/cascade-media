"use strict";

// "What your numbers need in space" on Storage estimator.
// GET /api/estimate/inputs: what was read from the services, and the numbers of the settings now:
//   {"state": "idle" | "running" | "done" | "error", "phase", "error", "old": read again?,
//    "inputs": null | {"read_at", "stale": [names], "total_tb", "film_gb_by_profile": {name: {"gb"}}, "film_profile",
//                      "keep": {"films", "shows"}, "notice": {...}, "keep_from_maintainerr": ["films", "shows"],
//                      "kept_profile": null | the profile of films with a heart, "picks_known", ...},
//    "saved": {"films", "shows", "first", "last", "previews"}}
// POST /api/estimate/refresh reads the services again and answers the same.
// GET /api/estimate?films&shows&first&last&previews[&keep&reserve&profile]: the answer for these numbers,
//   {"asked", "start": "2027-06", "result": {"free_tb": [month 0 to 36]}, "saved": null | {"free_tb"}, "sentence",
//   "second_line"} or {"error"}. saved null: a size that only the settings now need is not known.
//
// Everything in the panel is built once and only filled in anew, so no slider
// goes away under a finger. `moved` holds what somebody has changed; the rest
// follows the settings and Maintainerr.
(() => {
  const { h, plural } = App;
  const FIRST = "NEW_SHOW_FIRST_EPISODES", LAST = "NEW_SHOW_LAST_EPISODE", PREVIEWS = "NEW_SHOW_PREVIEWS";
  const note = (better) => "An estimate from your real sizes. It counts that one of ten new titles gets opened and then stays about two "
    + "months longer, and that an opened show stays for good while it is still running. "
    + (better ? `An opened film counts as one with a heart: its copy in ${better} stays for good. ` : "")
    + "If more gets opened or kept, the disks are full earlier, and the further away the month is, the more. "
    + "It informs you and never stops a download. The keep time itself is set in Maintainerr.";
  const SEASON = 11, FOR_EVER = 740;   // the far right of two sliders; the server knows both as 0

  let p = null, ui = null;
  let moved = {};         // films, shows, first, last, previews, keep, reserve, profile
  let asked = false;      // the services were asked once since this page was opened
  let failed = "", failedAt = null;   // why they could not even be asked, and what was known then
  let filled = false;     // the button "Use these numbers" was pressed

  // ── What the numbers are ──────────────────────────────────────────────────
  const inputs = () => p.data.inputs || {};
  const now = (key) => (key in moved ? moved[key] : p.data.saved[key]);   // undefined: the server's own idea
  const tb = (value) => `${Number(value.toFixed(1))} TB`;
  const days = (n) => (n ? plural(n, "day", "days") : "for ever");

  function keepWords() {
    if ("keep" in moved) return days(moved.keep);
    const { keep = {}, keep_from_maintainerr: known = [] } = inputs();
    if (!known.length) return `${days(keep.films)}, assumed`;
    return keep.films === keep.shows ? `as in Maintainerr, ${days(keep.films)}`
      : `as in Maintainerr: films ${days(keep.films)}, shows ${days(keep.shows)}`;
  }

  const tenth = () => Math.round(inputs().total_tb || 0) / 10;
  const reserve = () => ("reserve" in moved ? moved.reserve : tenth());
  const SLIDERS = {
    films: { label: "Films a week", min: 0, max: () => Math.max(30, p.data.saved.films), at: () => now("films"), words: () => (now("films") ? plural(now("films"), "film", "films") : "none") },
    shows: { label: "Shows a week", min: 0, max: () => Math.max(30, p.data.saved.shows), at: () => now("shows"), words: () => (now("shows") ? plural(now("shows"), "show", "shows") : "none") },
    first: { label: "First episodes of a show", min: 1, max: SEASON, at: () => (now("first") ? Math.min(now("first"), SEASON - 1) : SEASON),
      value: (at) => (at === SEASON ? 0 : at), words: () => (now("first") ? plural(now("first"), "episode", "episodes") : "whole season") },
    keep: { label: "Keep unopened titles for", min: 30, max: FOR_EVER, step: 10, value: (at) => (at === FOR_EVER ? 0 : at), words: keepWords,
      at: () => { const n = "keep" in moved ? moved.keep : Math.max(...Object.values(inputs().keep || { films: 180 })); return n ? Math.min(n, FOR_EVER - 10) : FOR_EVER; } },
    reserve: { label: "Space to keep free", min: 0, max: () => Math.max(20, Math.ceil((inputs().total_tb || 0) / 2) / 2), step: 0.5, at: reserve,
      words: () => (reserve() ? tb(reserve()) + ("reserve" in moved ? "" : ", a tenth of your disks") : "none") },
  };

  // ── The question to the server ────────────────────────────────────────────
  let timer = null, onItsWay = false, answered = "";

  function address() {
    const parts = ["films", "shows", "first"].map((key) => [key, now(key)])
      .concat(["last", "previews"].map((key) => [key, now(key) ? 1 : 0]), ["keep", "reserve", "profile"].filter((key) => key in moved).map((key) => [key, moved[key]]));
    return "/api/estimate?" + parts.map(([key, value]) => `${key}=${encodeURIComponent(value)}`).join("&");
  }
  // The same numbers have another answer once the library was read again or the settings were saved.
  const question = () => address() + JSON.stringify([p.data.saved, p.data.inputs]);

  function change(key, value) {
    moved[key] = value;
    clearTimeout(timer);
    timer = setTimeout(ask, 200);
    sync();
  }

  async function ask() {
    timer = null;
    const mine = question();
    if (onItsWay || mine === answered || !p.el.isConnected) return;
    onItsWay = true;
    const res = await App.api(address());
    onItsWay = false;
    if (mine !== question()) {   // moved in the meantime: this answer is about older numbers
      if (!timer) ask();
      return;
    }
    answered = mine;
    show(res);
  }

  const askAgain = () => { answered = ""; ask(); };

  // ── The answer ────────────────────────────────────────────────────────────
  function show(res) {
    const good = res.ok && !res.data.error;
    App.swap(ui.answer, good ? [h("p", { class: "est-sentence" }, res.data.sentence), h("p", {}, res.data.second_line)]
      : [h("p", { class: "msg-err" }, res.ok ? res.data.error : App.problem(res))]);
    if (res.ok && document.activeElement === ui.askAgain) ui.sliders.films.input.focus();   // the button that was pressed goes
    ui.askAgain.hidden = res.ok;
    ui.picture.hidden = !good;
    if (good) picture(res.data);
  }

  function picture(data) {
    const mine = data.result.free_tb, saved = data.saved && data.saved.free_tb, same = saved && mine.every((value, i) => value === saved[i]);
    const [year, first] = data.start.split("-").map(Number), months = mine.map((_, i) => new Date(year, first - 1 + i, 1));
    const name = (length) => months.map((day) => day.toLocaleDateString("en-GB", { month: length, year: "numeric" }));
    // The short names are American: British English has a "Sept" of four letters.
    const x = { name: "Month", short: months.map((day) => `${day.toLocaleDateString("en-US", { month: "short" })} ${day.getFullYear()}`), long: name("long") };
    const free = (value) => `${Math.max(0, value).toFixed(1)} TB`;
    const these = { name: "these numbers", look: "main", values: mine }, settings = { name: "your settings now", look: "now", values: saved };
    ui.chart.show({
      label: data.sentence, x, unit: "TB", caption: "Free space in each month",
      lines: !saved ? [these] : same ? [settings] : [these, settings],
      limit: data.asked.reserve > 0 ? { name: "your reserve", value: data.asked.reserve } : null,
      say: (i) => `${x.long[i]}: ${free(mine[i])} free${!saved ? "" : same ? " with your settings now" : `, with your settings now ${free(saved[i])}`}`,
    });
  }

  // ── Reading the services ──────────────────────────────────────────────────
  const running = () => p.busy || p.data.state === "running";

  async function read() {
    if (running()) return;
    failed = "";
    const res = await p.send("/api/estimate/refresh", {});
    if (res.ok) { p.use(res.data); return; }
    failed = App.problem(res);
    failedAt = p.data;
    p.repaint();
  }

  function fault() {
    if (running()) return "";
    if (failed && failedAt === p.data) return failed;   // an answer that came since is newer
    return p.data.state === "error" ? p.data.error || "Your library couldn't be read." : "";
  }

  let told = "";
  function syncReading() {
    const { read_at: at, stale = [] } = inputs(), wrong = fault();
    const phase = (p.data.state === "running" && p.data.phase) || "Reading your library", age = at ? `Read ${App.ago(at)}.` : "Nothing has been read yet.";
    const older = stale.length > 0 && `${stale.join(" and ")} didn't answer the last time, so ${stale.length > 1 ? "their" : "its"} numbers are older.`;
    const news = JSON.stringify([running(), wrong, phase, age, older]);
    if (news !== told) {   // not at every look: the spinner would start anew
      told = news;
      ui.reading.replaceChildren(...[running() ? App.busy(`${phase}…`) : wrong ? h("p", { class: "msg-err" }, wrong) : older && h("p", {}, older),
        (at || !running()) && h("p", { class: "muted" }, age)].filter(Boolean));
    }
    ui.read.textContent = running() ? "Reading…" : wrong || !at ? "Try again" : "Read again";
    ui.read.setAttribute("aria-disabled", String(running()));   // not disabled: it would lose the focus
  }

  // ── The numbers for the settings ──────────────────────────────────────────
  const forSettings = () => ({ [FIRST]: String(now("first")), [LAST]: String(Boolean(now("last"))), [PREVIEWS]: String(Boolean(now("previews"))) });
  const differs = () => Object.entries(forSettings()).some(([key, value]) => App.effective(key).trim().toLowerCase() !== value);

  function use() {
    filled = true;
    App.fill(forSettings());   // paints this panel too: the button is gone afterwards
    (ui.filled.hidden ? App.$("est-back") : ui.open).focus();   // hidden: only an unsaved change was taken back
  }

  // ── The panel ─────────────────────────────────────────────────────────────
  function slider(key, ...more) {
    const { label, min, value = (at) => at, step = 1 } = SLIDERS[key], id = "est-" + key;
    const input = h("input", { type: "range", id, min, step, oninput: () => change(key, value(Number(input.value))) });
    const words = h("span", { class: "est-words" });
    ui.sliders[key] = { input, words };
    return h("div", { class: "est-control" }, h("div", { class: "est-head" }, h("label", { htmlFor: id }, label), words), input, more);
  }

  function box(key, text) {
    const input = ui[key] = h("input", { type: "checkbox", id: "est-" + key, onchange: () => change(key, input.checked) });
    return h("label", { class: "est-box", htmlFor: "est-" + key }, input, text);
  }

  function build() {
    ui = { sliders: {}, reading: h("div", { class: "est-news" }), read: App.button("est-read", "Read again", read, "small"),
      answer: h("div", { role: "status" }), chart: App.lineChart("est-month"), assumed: h("p", { class: "muted" }),
      unknown: h("p", {}), note: h("p", { class: "muted est-note" }) };
    ui.profile = h("select", { id: "est-profile", onchange: () => change("profile", ui.profile.value) });
    ui.profiles = h("div", { class: "est-profile" }, h("label", { htmlFor: "est-profile" }, "Quality of the films"), ui.profile);
    ui.use = App.button("est-use", "Use these numbers", use, "primary");
    ui.page = App.sectionOf(FIRST);
    ui.open = App.link("est-open", `Open ${ui.page.title}`, () => App.go(ui.page.id, FIRST));
    ui.filled = h("p", {}, `Filled in on ${ui.page.title}. Press Save to keep them. The weekly numbers, the keep time and the reserve are only for this calculation. `, ui.open);
    ui.askAgain = App.button("est-ask-again", "Try again", askAgain);
    ui.askAgain.hidden = true;
    ui.picture = h("div", { hidden: true }, h("h3", {}, "Free space in the next three years"), ui.chart.el);
    ui.all = h("div", { class: "est" },
      h("div", { class: "est-controls" }, slider("films", ui.profiles), slider("shows"),
        slider("first", box("last", "Also the last episode"), box("previews", "Episode 1 of the other seasons")), slider("keep"), slider("reserve")),
      ui.assumed, ui.unknown,
      h("div", { class: "actions" }, App.button("est-back", "Back to my settings", back), ui.use),
      ui.filled, ui.answer, ui.askAgain, ui.picture, ui.note);
  }

  function back() {
    moved = {};
    clearTimeout(timer);
    timer = null;
    sync();
  }

  let offered = "";
  function syncProfiles() {
    const films = inputs().film_gb_by_profile || {}, usual = inputs().film_profile, names = Object.keys(films);
    if (moved.profile && !films[moved.profile]) delete moved.profile;
    const size = (gb) => (gb >= 10 ? Math.round(gb) : Number(gb.toFixed(1)));
    const news = JSON.stringify([films, usual]);
    if (news !== offered) {
      offered = news;
      ui.profile.replaceChildren(...(films[usual] ? [] : [h("option", { value: "" }, "As new films get it")]),
        ...names.map((name) => h("option", { value: name }, `${name}, about ${size(films[name].gb)} GB a film`)));
    }
    ui.profile.value = moved.profile || (films[usual] ? usual : "");
    ui.profiles.hidden = names.length < 2;
  }

  function syncAssumed() {
    const { keep = {}, notice = {}, keep_from_maintainerr: known = [], picks_known: own, kept_profile: better } = inputs();
    ui.note.textContent = note(better);
    ui.unknown.hidden = own !== false;
    ui.unknown.textContent = `${App.field("SEERR_USER_ID").label} on ${App.sectionOf("SEERR_USER_ID").title} was empty when your library was read. So your own new titles `
      + "count twice here, and of those on the disks only what Maintainerr has planned already is expected to leave.";
    const kinds = ["films", "shows"].filter((kind) => !known.includes(kind)), [kind] = kinds;
    ui.assumed.hidden = !kinds.length || "keep" in moved;
    if (kind) {
      ui.assumed.textContent = `${kinds.length > 1 ? "Maintainerr is not connected or has no such rule" : `Maintainerr has no such rule for ${kind}`}, `
        + `so ${days(keep[kind])} and ${days(notice[kind])}' notice are assumed.`;
    }
  }

  /** Fill in what is known now. Nothing is built anew, and a slider already where it belongs is not touched. */
  function sync() {
    syncReading();
    ui.all.hidden = !p.data.inputs;
    if (!p.data.inputs) return;
    for (const key of ["films", "shows"]) if (key in moved) moved[key] = Math.min(moved[key], SLIDERS[key].max());   // the settings are lower now
    for (const [key, { max, at, words }] of Object.entries(SLIDERS)) {
      const { input, words: beside } = ui.sliders[key];
      const most = String(typeof max === "function" ? max() : max);
      if (input.max !== most) input.max = most;
      if (!(key in moved) || document.activeElement !== input) input.value = at();
      beside.textContent = words();
      input.setAttribute("aria-valuetext", words());
    }
    for (const key of ["last", "previews"]) {
      ui[key].checked = !now("first") || Boolean(now(key));
      ui[key].disabled = !now("first");   // a whole season has them all
    }
    syncProfiles();
    syncAssumed();
    const other = differs();
    if (!other && ![FIRST, LAST, PREVIEWS].some((key) => App.state.pending.has(key))) filled = false;   // saved
    ui.use.hidden = !other;
    ui.filled.hidden = other || !filled;
    ui.chart.fit();
    if (!timer && question() !== answered) ask();
  }

  function update() {
    if (p.data.old && !running() && !asked && !p.error) {
      asked = true;
      Promise.resolve().then(read);   // not in the middle of painting
    }
    sync();
  }

  p = App.panel("estimator", {
    title: "What your numbers need in space",
    url: "/api/estimate/inputs",
    follows: true,
    poll: (data) => (data.state === "running" ? 2000 : 0),
    say: () => (p && p.data ? (running() ? "Reading your library." : fault()) : ""),
    paint: () => {
      if (!ui) build();
      update();
      return [h("div", { class: "est-read" }, ui.reading, ui.read), ui.all];
    },
    update,
  });

  // The next opening of the page may ask the services again, however this one went.
  const leave = p.leave;
  p.leave = () => { asked = false; leave(); };
})();
