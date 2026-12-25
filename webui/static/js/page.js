"use strict";

// The frame around the settings: menu, notices, the strip that says what is live,
// the page itself, the save bar, dialogs and the restart.
// Adds to App: render, go, save, discard, load, restart, testConnections, ask, show, changed, renderMenu, useNews.
(() => {
  const { $, h, state, swap, button, link, plural } = App;

  const sections = () => state.config.sections;
  const current = () => sections().find((section) => section.id === state.section)
    || sections().find((section) => section.id === "overview") || sections()[0];
  const features = () => state.config.features || [];
  const waiting = () => state.config.waiting || [];
  const isOn = (key) => App.savedValue(key).toLowerCase() === "true";

  // ── Menu ──────────────────────────────────────────────────────────────────
  function menuGroups() {
    const known = (state.config.groups || []).map((g) => (Array.isArray(g) ? { id: g[0], title: g[1] } : g));
    const used = known.map((g) => ({ ...g, pages: sections().filter((section) => section.nav === g.id) }));
    const rest = sections().filter((section) => !known.some((g) => g.id === section.nav));
    if (rest.length) used.push({ id: "other", title: "Other", pages: rest });
    return used.filter((g) => g.pages.length).map((g) => ({ id: g.id, title: g.title, pages: g.pages.map((section) => ({
      id: section.id,
      title: section.title,
      unsaved: section.fields.filter((f) => state.pending.has(f.key)).length,
      dry: features().some((f) => f.page === section.id && f.mode === "dry-run"),
      alarm: (section.panels || []).concat(section.panels_after || []).some((id) => {
        const p = App.panels.get(id);
        return Boolean(p && p.data && p.def.attention && p.def.attention(p.data));
      }),
    })) }));
  }

  let drawn = "";
  App.renderMenu = () => {
    if (!state.config) return;
    const groups = menuGroups();
    const here = state.query ? null : current().id;
    // Drawn again only when it differs: an open menu on a phone would close.
    const look = JSON.stringify([groups, here]);
    if (look === drawn) return;
    drawn = look;

    swap($("nav"), groups.map((g) => h("div", { class: "nav-group", role: "group", "aria-labelledby": "group-" + g.id },
      h("div", { class: "nav-title", id: "group-" + g.id }, g.title),
      g.pages.map((page) => h("button", {
        type: "button", class: "nav-item", id: "nav-" + page.id, "aria-current": page.id === here ? "page" : null,
        onclick: () => App.go(page.id),
      }, h("span", { class: "nav-name" }, page.title),
        page.dry && h("span", { class: "nav-dry" }, "dry run"),
        page.unsaved ? h("span", { class: "nav-dot", title: "Unsaved changes" }, page.unsaved, h("span", { class: "sr-only" }, " unsaved"))
          : page.alarm && h("span", { class: "nav-warn", title: "Needs your attention" }, "!"))))));

    const select = $("nav-select");
    select.replaceChildren(
      ...(here ? [] : [h("option", { value: "", selected: true, disabled: true }, "Search results")]),
      ...groups.map((g) => h("optgroup", { label: g.title }, g.pages.map((page) => {
        const notes = [page.dry && "dry run", page.unsaved && `${page.unsaved} unsaved`, page.alarm && "needs attention"].filter(Boolean);
        return h("option", { value: page.id, selected: page.id === here }, page.title + (notes.length ? ` (${notes.join(", ")})` : ""));
      }))));
    select.value = here || "";
  };

  /** Open a page. With `key`, go on to that setting. */
  App.go = (id, key) => {
    state.section = id;
    state.query = "";
    $("search").value = "";
    // The back button and a reload come back here. An address without a page means the first one.
    if ((location.hash || "#overview") !== "#" + id) location.hash = id;
    App.render();
    if (key && App.focusField(key)) return;
    window.scrollTo(0, 0);
    $("section-title").focus({ preventScroll: true });
  };

  // ── Notices ───────────────────────────────────────────────────────────────
  const notice = (kind, text, ...rest) => h("div", { class: "notice " + kind }, h("span", {}, text), ...rest);
  const restartButton = (id) => button(id, "Restart now", () => App.restart(), "small");

  function say(kind, text, ms) {
    const flash = state.flash = text ? { kind, text } : null;
    $("flash").replaceChildren(...(flash ? [notice(kind, text)] : []));
    if (flash && ms) setTimeout(() => { if (state.flash === flash) say(); }, ms);
  }

  /** What is true on every page: dry run for everything, and changes that wait for a restart. */
  function renderNotices() {
    const parts = [];
    const dry = state.dryRun;
    const unsettled = waiting().includes("DRY_RUN");
    if (dry && unsettled) {
      parts.push(notice("dry", "You switched on Dry run for everything. Some parts keep working live until a restart.",
        restartButton("dry-restart")));
    } else if (unsettled) {
      parts.push(notice("dry", "You switched off Dry run for everything. Some parts keep to it until a restart.", restartButton("dry-restart")));
    } else if (dry || features().some((f) => f.global)) {
      const home = App.sectionOf("DRY_RUN");
      parts.push(notice("dry", "Dry run is on for everything. Nothing is requested, unlocked, moved or removed.",
        home && button("dry-change", "Change this", () => App.go(home.id, "DRY_RUN"), "small")));
    }
    const others = waiting().filter((key) => key !== "DRY_RUN");
    if (others.length) {
      const labels = others.map((key) => (App.field(key) || { label: key }).label);
      const list = labels.slice(0, 4).join(", ") + (labels.length > 4 ? ` and ${labels.length - 4} more` : "");
      parts.push(notice("warn", `${others.length === 1 ? "A saved change starts" : "Saved changes start"} after a restart: ${list}.`, restartButton("notice-restart")));
    }
    swap($("notices"), parts);
  }

  // ── The strip: live, dry run or off ───────────────────────────────────────
  const SAYS = {
    on: ["Live.", " It changes things by itself."],
    "dry-run": ["Dry run.", " It only lists what it would do. Nothing is changed."],
    off: ["Off.", " It does nothing."],
  };
  const OWN = ["Live.", " It only writes to its own database."];   // features.py, "own"

  function renderStrip(section) {
    const parts = section ? features().filter((f) => f.page === section.id) : [];
    const lines = parts.map((f) => {
      const [word, rest] = (f.own && f.mode === "on" && OWN) || SAYS[f.mode] || ["Unknown.", " Reload the page to look again."];
      return h("li", { class: "strip-line " + f.mode }, App.shape((App.MODES[f.mode] || ["off"])[0]),
        h("span", {}, h("span", { class: "strip-part" }, f.title), h("strong", {}, word), rest));
    });
    if (parts.some((f) => f.waiting)) {
      lines.push(h("li", { class: "strip-line waits" },
        h("span", {}, "You saved a change that starts after a restart."), restartButton("strip-restart")));
    }
    const strip = $("strip");
    strip.hidden = !lines.length;
    swap(strip, lines);
  }

  /** Newer news about the parts than the settings have: menu, notices and strip follow, fields in use are not touched. */
  App.useNews = (news) => {
    const other = (news.dry_run === true) !== isOn("DRY_RUN") || JSON.stringify(waiting()) !== JSON.stringify(news.waiting || []);
    state.config.features = news.features;
    state.config.waiting = news.waiting || [];
    state.dryRun = news.dry_run === true;
    App.renderMenu();
    renderNotices();
    renderStrip(state.query ? null : current());
    if (other) lookAgain();
  };

  /** Another window has saved something: read the settings again, unless this one has changes or a newer answer. */
  async function lookAgain() {
    const known = state.config;
    if (state.pending.size) return;
    const res = await App.api("/api/config");
    if (!res.ok || state.pending.size || state.config !== known) return;
    useConfig(res.data);
    App.render();
  }

  // ── Save bar ──────────────────────────────────────────────────────────────
  function renderSaveBar() {
    const n = state.pending.size;
    $("savebar").hidden = n === 0;
    $("savebar-text").textContent = plural(n, "unsaved change", "unsaved changes");
  }

  /** Something in a field changed. */
  App.changed = () => {
    renderSaveBar();
    App.renderMenu();
    App.followPanels();
    if (state.flash && state.flash.kind === "err" && !Object.keys(state.errors).length) say();
  };

  // ── The page ──────────────────────────────────────────────────────────────
  const card = (fields) => h("div", { class: "card" }, fields.map(App.fieldRow));

  /** Fields of one group stand together under its name; the ones without come first. */
  function fieldBlocks(fields) {
    const groups = new Map([["", []]]);
    for (const f of fields) {
      const name = f.group || "";
      if (!groups.has(name)) groups.set(name, []);
      groups.get(name).push(f);
    }
    return [...groups].filter(([, members]) => members.length).map(([name, members]) => {
      const block = h("div", { class: "block" }, name && h("h2", { class: "group-title" }, name), card(members));
      App.watchRows(block, members);
      return block;
    });
  }

  const opened = new Set();   // pages whose Advanced part the user opened
  function advancedBlock(section, fields) {
    const busyInside = () => fields.some((f) => state.pending.has(f.key) || state.errors[f.key]);
    const block = h("details", { class: "advanced", open: opened.has(section.id) || busyInside() },
      h("summary", { id: "advanced-" + section.id }, "Advanced", h("span", { class: "muted" }, ` ${plural(fields.length, "setting", "settings")} you rarely need`)),
      card(fields));
    block.addEventListener("toggle", () => {
      if (block.open) opened.add(section.id); else opened.delete(section.id);
      if (!block.open && busyInside()) block.open = true;   // a changed or wrong field is never hidden
    });
    App.watchRows(block, fields);
    return block;
  }

  App.render = () => {
    if (!state.config) return;
    const q = state.query.trim().toLowerCase();
    const section = current();
    state.section = section.id;
    App.renderMenu();
    renderSaveBar();
    renderNotices();
    renderStrip(q ? null : section);
    App.startRows();
    if (q) renderSearch(q); else renderPage(section);
    App.syncRows();
  };

  function renderPage(section) {
    $("section-title").textContent = section.title;
    $("section-intro").textContent = section.intro || "";
    document.title = `${section.title} · Cascade Media`;
    const known = (ids) => (ids || []).filter((id) => App.panels.has(id));
    const above = known(section.panels), below = known(section.panels_after);
    const isAdvanced = (f) => f.advanced || f.readonly;
    const advanced = section.fields.filter(isAdvanced);
    swap($("fields"), [
      above.map((id) => App.panels.get(id).el),
      fieldBlocks(section.fields.filter((f) => !isAdvanced(f))),
      advanced.length > 0 && advancedBlock(section, advanced),
      below.map((id) => App.panels.get(id).el),
    ]);
    App.showPanels(above.concat(below));
  }

  function renderSearch(q) {
    $("section-title").textContent = "Search results";
    $("section-intro").textContent = "";
    document.title = "Search · Cascade Media";
    const blocks = [];
    for (const section of sections()) {
      const hits = section.fields.filter((f) => [f.label, f.key, f.help, f.group].join(" ").toLowerCase().includes(q));
      if (hits.length) blocks.push(h("div", { class: "block" }, h("h2", { class: "group-title" }, section.title), card(hits)));
    }
    swap($("fields"), blocks.length ? blocks : [h("div", { class: "empty" }, `No settings match "${state.query.trim()}".`)]);
    App.showPanels([]);
  }

  // ── Loading and saving ────────────────────────────────────────────────────
  function useConfig(config) {
    state.config = config;
    state.dryRun = isOn("DRY_RUN");
    $("version").textContent = config.version ? `Cascade Media v${config.version}` : "";
  }

  App.load = async () => {
    const res = await App.api("/api/config");
    if (!res.ok) {
      $("section-title").textContent = "The settings couldn't be loaded";
      $("section-intro").textContent = App.problem(res);
      swap($("fields"), [button("load-again", "Try again", App.load)]);
      return false;
    }
    useConfig(res.data);
    if (!state.section) state.section = location.hash.slice(1);
    App.render();
    App.startPanels();
    return true;
  };

  /** Go to the first wrong setting: in the search results, on the open page, or where it is. */
  function showFirstError() {
    App.render();
    const isWrong = (f) => Boolean(state.errors[f.key]);
    if (App.allFields().some((f) => isWrong(f) && App.focusField(f.key))) return;
    const section = sections().find((one) => one.fields.some(isWrong));
    if (section) App.go(section.id, section.fields.find(isWrong).key);
  }

  /** What to say when a save failed. An answer that is not ours tells nothing about what the server did. */
  function whyNotSaved(res) {
    if (res.status === 401) return "You are no longer signed in. Reload the page and sign in again. Nothing was saved.";
    if (!res.data) return "The server didn't answer. It is not certain that your changes were saved. Press Save again.";
    return App.problem(res).replace(/[^.!?]$/, "$&.") + " Nothing was saved.";
  }

  App.save = async () => {
    const sent = new Map(state.pending);
    if (!sent.size || $("btn-save").disabled) return;
    const body = { set: {}, reset: [] };
    for (const [key, p] of sent) {
      if (p.reset) body.reset.push(key); else body.set[key] = p.value;
    }
    $("btn-save").disabled = true;
    const before = new Map([...sent.keys()].map((key) => [key, App.field(key)]).filter(([, f]) => f)
      .map(([key, f]) => [key, f.source !== "gui" ? { reset: true } : f.type === "secret" ? null : { value: String(f.value || "") }]));
    state.saving = sent;
    const res = await App.api("/api/config", body);
    state.saving = null;
    $("btn-save").disabled = false;
    const settle = () => {   // changed while it was on its way: compare with what counts now
      for (const [key, p] of sent) {
        const now = state.pending.get(key), f = App.field(key);
        if (now && now !== p && f && f.type !== "secret" && !now.reset) App.setPending(f, now.value);
      }
    };

    if (res.ok) {
      for (const [key, p] of sent) {
        if (state.pending.get(key) === p) state.pending.delete(key);   // typed since: still unsaved
        else if (!state.pending.has(key) && before.get(key)) state.pending.set(key, before.get(key));   // undone since: wants to go back
      }
      state.errors = {};
      App.forgetNames();   // an address or key may have changed
      useConfig(res.data.config);
      settle();
      say("ok", waiting().length ? "Saved. Part of it starts after a restart, see the top of the page."
        : "Saved. The new settings count from the next check or nightly search.", 8000);
      App.render();
      const active = document.activeElement;
      if ($("savebar").hidden && (!active || active === document.body || active.id === "btn-save")) {
        $("section-title").focus({ preventScroll: true });   // the button that was pressed is gone
      }
      App.reloadPanels();
      return;
    }
    if (res.data) {   // without an answer nobody knows what counts now
      settle();
      App.changed();
    }
    if (res.data && res.data.errors) {
      state.errors = res.data.errors;
      const n = Object.keys(state.errors).length;
      const strays = Object.keys(state.errors).filter((key) => !App.field(key)).map((key) => ` ${key === "_" ? "" : key + ": "}${state.errors[key]}`);
      say("err", `Nothing was saved. ${n === 1 ? "1 setting needs" : n + " settings need"} fixing.${strays.join("")}`);
      showFirstError();
      return;
    }
    say("err", whyNotSaved(res));
  };

  App.discard = () => {
    state.pending.clear();
    state.errors = {};
    say();
    App.render();
    App.followPanels();
    $("section-title").focus({ preventScroll: true });   // the button that was pressed is gone
  };

  // ── Dialog. showModal() keeps the focus inside, and Escape closes it. ─────
  const dialog = () => $("dialog");
  let locked = false, answer = null, opener = "", turn = 0;

  function openDialog(title, nodes, buttons, lock) {
    settle(false);   // whoever still waits for an answer gets a no
    locked = Boolean(lock);
    $("dialog-title").textContent = title;
    $("dialog-body").replaceChildren(...nodes.flat(Infinity).filter(Boolean).map((n) => (n.nodeType ? n : h("p", {}, n))));
    $("dialog-actions").replaceChildren(...buttons);
    if (!dialog().open) {
      opener = document.activeElement ? document.activeElement.id : "";
      dialog().showModal();
    }
    return turn += 1;
  }

  function settle(yes) {
    const waitingFor = answer;
    answer = null;
    if (waitingFor) waitingFor(yes);
  }

  function closeDialog(yes) {
    locked = false;
    settle(yes === true);
    if (dialog().open) dialog().close();
  }

  App.wireDialog = () => {
    dialog().addEventListener("cancel", (e) => { if (locked) e.preventDefault(); });
    dialog().addEventListener("close", () => {
      if (dialog().open) return;   // opened again in the meantime
      if (locked) { dialog().showModal(); return; }   // a second Escape gets past "cancel"
      settle(false);
      const active = document.activeElement;
      if (!active || active === document.body) ((opener && $(opener)) || $("section-title")).focus({ preventScroll: true });
    });
  };

  App.show = (title, ...nodes) => openDialog(title, nodes, [button("dialog-close", "Close", closeDialog)]);

  App.ask = ({ title, body, ok, cancel }) => {
    openDialog(title, [body], [button("dialog-cancel", cancel || "Cancel", closeDialog), button("dialog-ok", ok, () => closeDialog(true), "primary")]);
    return new Promise((resolve) => { answer = resolve; });
  };

  // ── Connection test and restart ───────────────────────────────────────────
  App.testConnections = async () => {
    const note = state.pending.size ? h("p", { class: "muted" }, "This tests the saved settings. Your unsaved changes are not part of it.") : null;
    const mine = App.show("Test connections", note, App.busy("Checking every service. This can take up to a minute…"));
    const res = await App.api("/api/validate", {});
    if (mine !== turn || !dialog().open) return;   // closed while it ran
    if (!res.ok) {
      App.show("The test didn't run", res.status ? App.problem(res) : "The server didn't answer.");
      return;
    }
    const lines = String(res.data.output || "").split("\n").flatMap((line) => {
      const kind = line.includes("✓") ? "pass" : line.includes("✗") ? "fail" : null;
      return [kind ? h("span", { class: kind }, line) : line, "\n"];
    });
    App.show(res.data.ok ? "All required services answer" : "Some checks failed", note, h("pre", { class: "output" }, lines));
  };

  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  App.restart = async () => {
    const sure = await App.ask({
      title: "Restart the scheduler?",
      body: ["A check or nightly search that is running now stops, and starts again with the next one.",
        state.pending.size > 0 && "Your unsaved changes stay on this page, but they are not part of the restart."],
      ok: "Restart now",
    });
    if (!sure) return;
    const asked = Date.now();
    const wait = () => openDialog("Restarting", [App.busy("Waiting for the scheduler to come back…")], [], true);
    wait();
    let res = await App.api("/api/restart", {});
    if (res.status === 409) {
      const force = await App.ask({
        title: "Something is still running",
        body: [App.problem(res), "If you restart anyway, it stops and its result is lost."],
        ok: "Restart anyway",
      });
      if (!force) return;
      wait();
      res = await App.api("/api/restart", { force: true });
    }
    if (!res.ok && res.status) {   // status 0: the connection may drop while it restarts
      App.show("No restart", App.problem(res));
      return;
    }
    await pause(2500);
    while (Date.now() - asked < 90000) {
      const config = await App.api("/api/config");
      // Up for a shorter time than we wait: this is the new process, not the old one shutting down.
      if (config.ok && config.data.uptime_seconds * 1000 <= Date.now() - asked) {
        useConfig(config.data);
        closeDialog();
        say("ok", "Restarted. All saved settings count now.", 8000);
        App.render();
        App.reloadPanels();
        return;
      }
      await pause(1500);
    }
    App.show("The restart takes longer than expected",
      "The scheduler hasn't answered for 90 seconds. Look at the container's log in Unraid, then reload this page.");
  };
})();
