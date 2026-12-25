"use strict";

// Every setting on the page: its control, the line below it, and when it shows.
// Adds to App: fieldRow, focusField, syncRows, setPending, visible, firstError, forgetNames, namesFor.
(() => {
  const { $, h, state, shownValue, effective } = App;

  const rows = new Map();    // KEY -> {row, focus()}: the rows on the open page
  let watchers = [];         // blocks that show or hide with their rows

  // ── Changes ───────────────────────────────────────────────────────────────
  const split = (text) => text.split(",").map((part) => part.trim()).filter(Boolean);

  /** For comparing only: spaces in a list, and the order and spelling of people, make no difference. */
  function plainForm(f, value) {
    if (["bool", "mode", "select"].includes(f.type)) return value.toLowerCase();
    if (f.type !== "list") return value;
    return (f.suggest_from ? split(value).map(plain).sort() : split(value)).join(",");
  }

  /** Note a change. A value that is what counts already, typed default included, is none. */
  App.setPending = (f, value) => {
    const same = f.type === "secret" ? value === ""
      : value === "" ? !f.value : plainForm(f, value) === plainForm(f, String(f.value || f.default || ""));
    // While a save is on its way, going back to the old value is a change too.
    if (same && !(state.saving && state.saving.has(f.key) && f.type !== "secret")) state.pending.delete(f.key);
    else state.pending.set(f.key, { value });
    delete state.errors[f.key];
  };

  /** show_if: a rule or a list of rules, {KEY: [values]}. All keys of a rule must
   *  match, any rule shows the field. A changed or wrong field is never hidden. */
  App.visible = (f) => {
    if (!f.show_if || state.pending.has(f.key) || state.errors[f.key]) return true;
    return [f.show_if].flat().some((rule) => Object.entries(rule).every(([key, values]) =>
      [values].flat().some((v) => String(v).toLowerCase() === effective(key).toLowerCase())));
  };

  // ── Names from Jellyfin and Radarr ────────────────────────────────────────
  const names = new Map();    // address -> [{value, label}]
  const asking = new Map();   // address -> the request on its way, for every field and redraw that wants it
  const address = (f) => (f.suggest_from.startsWith("/") ? f.suggest_from : "/api/lookup/" + f.suggest_from);
  App.forgetNames = () => { names.clear(); asking.clear(); };

  function loadNames(f) {
    const url = address(f);
    if (!asking.has(url)) {
      const mine = App.api(url).then((res) => {
        const items = res.ok && Array.isArray(res.data.items) ? res.data.items : [];
        if (asking.get(url) === mine) {   // else: asked with settings that have been changed since
          asking.delete(url);
          if (items.length) names.set(url, items);
        }
        return res.ok ? (items.length ? "" : "The list of names is empty.") : App.problem(res);
      });
      asking.set(url, mine);
    }
    return asking.get(url);
  }

  /** The names for a setting, for a panel: {items, fault}. One request for the fields and the panels together. */
  App.namesFor = async (f) => {
    const fault = names.has(address(f)) ? "" : await loadNames(f);
    return { items: names.get(address(f)) || [], fault };
  };

  const plain = (text) => String(text).trim().toLowerCase().replace(/-/g, "");
  // An ID may be written with or without dashes, and a person by name. A name that
  // is its own value (a Radarr profile) has to match exactly.
  const hasId = (item, text) => item.value === text || (item.value !== item.label && text !== "" && plain(item.value) === plain(text));
  const isItem = (item, text) => hasId(item, text) || (item.value !== item.label && text !== "" && plain(item.label) === plain(text));
  const looksLikeId = (text) => /^[0-9a-f]{32}$/.test(plain(text));

  // ── Controls. Each returns {el, focus}. ───────────────────────────────────
  const inputMode = { int: "numeric", float: "decimal", url: "url" };

  function described(f) {
    return { "aria-describedby": `${f.help ? `d-${f.key} ` : ""}e-${f.key}`, "aria-invalid": state.errors[f.key] ? "true" : "false" };
  }

  /** Names, addresses and keys: the phone must not correct them. */
  function asTyped(input) {
    for (const [name, value] of [["autocapitalize", "none"], ["autocorrect", "off"], ["spellcheck", "false"]]) input.setAttribute(name, value);
    return input;
  }

  function textInput(f, changed, extra) {
    const small = ["int", "float", "time"].includes(f.type);
    const input = h("input", {
      type: "text", id: "f-" + f.key, class: small ? "num" : "", value: shownValue(f),
      placeholder: f.placeholder || f.default || "", disabled: Boolean(f.readonly),
      autocomplete: "off",
      inputMode: inputMode[f.type] || "text", ...described(f), ...extra,
      oninput: () => { App.setPending(f, input.value.trim()); changed(); },
    });
    return asTyped(input);
  }

  function choose(f, changed, options, current) {
    const select = h("select", { id: "f-" + f.key, disabled: Boolean(f.readonly), ...described(f),
      onchange: () => { App.setPending(f, select.value); changed(); } },
      options.map(([value, label]) => h("option", { value, selected: value === current }, label)));
    return select;
  }

  /** Buttons that switch one entry of a comma-separated input on or off. */
  function chips(f, input, items, changed, member) {   // item.stray: a value that does nothing; it can only be taken out
    const buttons = items.map((item) => h("button", {
      type: "button", class: "chip", title: item.stray && "Take it out", onclick: () => {
        const now = split(input.value);
        const next = now.some((text) => member(item, text)) ? now.filter((text) => !member(item, text)) : now.concat(item.value);
        input.value = next.join(",");
        App.setPending(f, input.value);
        changed();
        if (item.stray) buttons[0].focus();   // this one is gone now
      },
    }, item.label));
    const sync = () => {
      const now = split(input.value);
      buttons.forEach((b, i) => {
        const chosen = now.some((text) => member(items[i], text));
        if (items[i].stray) b.hidden = !chosen; else b.setAttribute("aria-pressed", chosen ? "true" : "false");
      });
    };
    sync();
    return { sync, buttons, el: h("div", { class: "chips", role: "group", "aria-labelledby": "l-" + f.key }, buttons) };
  }

  const controls = {
    bool(f, changed) {
      const on = effective(f.key).toLowerCase() === "true";
      const word = h("span", { class: "state" }, on ? "On" : "Off");
      const box = h("input", { type: "checkbox", id: "f-" + f.key, checked: on, disabled: Boolean(f.readonly), ...described(f),
        onchange: () => { App.setPending(f, box.checked ? "true" : "false"); word.textContent = box.checked ? "On" : "Off"; changed(); } });
      return { el: h("label", { class: "switch" }, box, h("span", { class: "track" }), word), focus: box };
    },

    mode(f, changed) {
      const current = effective(f.key).toLowerCase();
      const boxes = [];
      const el = h("div", { class: "modes", id: "f-" + f.key, role: "radiogroup", "aria-labelledby": "l-" + f.key, ...described(f) },
        [["off", "Off"], ["dry-run", "Dry run"], ["on", "On"]].map(([value, label]) => {
          const box = h("input", { type: "radio", name: "f-" + f.key, id: `f-${f.key}-${value}`, value, checked: value === current,
            disabled: Boolean(f.readonly), onchange: () => { if (box.checked) { App.setPending(f, value); changed(); } } });
          boxes.push(box);
          return h("label", { class: "mode" }, box, h("span", { class: value }, App.shape(App.MODES[value][0]), label));
        }));
      return { el, focus: boxes.find((box) => box.checked) || boxes[0] };
    },

    select(f, changed) {
      const labels = f.labels || {}, now = effective(f.key);
      const options = f.choices.map((c) => [c, labels[c] || c]);
      const match = f.choices.find((c) => c.toLowerCase() === now.toLowerCase());   // the program ignores case too
      if (match === undefined) options.unshift([now, `${now} (not in the list)`]);
      const el = choose(f, changed, options, match === undefined ? now : match);
      return { el, focus: el };
    },

    secret(f, changed) {
      const p = state.pending.get(f.key);
      const clearing = Boolean(p) && !p.reset && p.value === "";
      const resting = f.is_set ? "Saved. Type to replace it" : "Not set";
      const input = h("input", { type: "password", id: "f-" + f.key, autocomplete: "new-password", ...described(f),
        value: p && !p.reset ? p.value : "",
        placeholder: clearing ? "Will be cleared when you save" : resting,
        oninput: () => {
          App.setPending(f, input.value.trim());   // spaces alone are nothing typed, not an empty key
          if (!state.pending.has(f.key)) {   // that also takes back a Clear
            input.placeholder = resting;
            if (clear) clear.hidden = false;
          }
          changed();
        } });
      asTyped(input);
      const show = h("button", { type: "button", class: "btn small", onclick: () => {
        input.type = input.type === "password" ? "text" : "password";
        show.textContent = input.type === "password" ? "Show" : "Hide";
      } }, "Show");
      const clear = f.is_set && h("button", { type: "button", class: "btn small", title: "Remove this value", hidden: clearing,
        onclick: () => { state.pending.set(f.key, { value: "" }); redraw(f.key); } }, "Clear");
      return { el: h("div", { class: "secret-row" }, input, show, clear), focus: input };
    },

    list(f, changed) {
      let bar = null;
      const input = textInput(f, () => { if (bar) bar.sync(); changed(); });
      if (!f.suggest) return { el: input, focus: input };
      bar = chips(f, input, f.suggest.map((name) => ({ value: name, label: name })), () => { bar.sync(); changed(); }, (item, text) => item.value === text);
      return { el: h("div", {}, input, bar.el), focus: input };
    },

    text(f, changed) {
      const input = textInput(f, changed);
      return { el: input, focus: input };
    },
  };

  /** People as buttons with their names; the IDs stay reachable below them. The program
   *  compares IDs only in these settings, so a saved name must not look chosen. */
  function peopleChips(f, changed, items) {
    let bar = null;
    const input = textInput(f, () => { bar.sync(); changed(); }, { "aria-label": f.label + ": IDs, separated by commas" });
    const strangers = split(shownValue(f)).filter((text) => !items.some((item) => hasId(item, text)))
      .map((text) => (looksLikeId(text) ? { value: text, label: `Unknown (…${text.slice(-6)})` }
        : { value: text, label: `${text} (not an ID, take it out)`, stray: true }));
    bar = chips(f, input, items.concat(strangers), () => { bar.sync(); changed(); }, hasId);
    const ids = h("details", { class: "ids" }, h("summary", {}, "Show the IDs"), input);
    return { el: h("div", {}, bar.el, ids), focus: bar.buttons[0] };
  }

  function nameSelect(f, changed, items) {
    // The saved spelling stays the value of its entry, so choosing it again is no change.
    const options = items.map((item) => [isItem(item, f.value) ? f.value : item.value, item.label]);
    const now = shownValue(f);
    const match = items.findIndex((item) => isItem(item, now));
    const current = match < 0 ? now : options[match][0];
    if (now && match < 0) options.unshift([now, `${now} (not in the list)`]);
    if (f.default) options.unshift(["", `Default: ${f.default}`]); else options.unshift(["", "Not set"]);
    const el = choose(f, changed, options, current);
    return { el, focus: el };
  }

  function withSuggestions(f, changed, items) {
    const input = textInput(f, changed, { list: "s-" + f.key });
    return { el: h("div", {}, input, h("datalist", { id: "s-" + f.key }, items.map((item) => h("option", { value: item.value }, item.label)))), focus: input };
  }

  /** suggest_from: a plain text field until the names are there, and when they can't be read. */
  function named(f, changed) {
    const items = names.get(address(f));
    if (items && f.free) return withSuggestions(f, changed, items);
    if (items) return (f.type === "list" ? peopleChips : nameSelect)(f, changed, items);
    const input = textInput(f, changed);
    const note = h("p", { class: "field-note" }, "Loading the names…");
    loadNames(f).then((fault) => {
      const mine = rows.get(f.key);
      if (!mine || !mine.row.contains(input)) return;   // the page has moved on
      if (fault) note.textContent = `${fault} You can type here instead.`;
      else if (document.activeElement === input) note.hidden = true;   // never pull a field away while someone types
      else redraw(f.key, false);
    });
    return { el: h("div", {}, input, note), focus: input };
  }

  function control(f, changed) {
    if (f.suggest_from && !f.readonly) return named(f, changed);
    return (controls[f.type] || controls.text)(f, changed);
  }

  // ── The row around a control ──────────────────────────────────────────────
  function meta(f) {
    const p = state.pending.get(f.key);
    const tag = (kind, text, title) => h("span", { class: "tag" + (kind ? " " + kind : ""), title }, text);
    const change = (id, text, fn) => App.link(`${id}-${f.key}`, text, () => { fn(); redraw(f.key); });
    const items = [];
    if (f.readonly) {
      items.push(tag("", "Locked"));
    } else if (p) {
      items.push(tag("gui", p.reset ? "Will revert" : "Unsaved"),
        change("undo", "Undo", () => { state.pending.delete(f.key); delete state.errors[f.key]; }));
    } else if (f.source === "gui") {
      const inEnv = f.type === "secret" ? f.env_is_set : f.env_value != null;
      items.push(tag("gui", "Set here"),
        change("revert", inEnv ? "Revert to .env value" : "Revert to default", () => { state.pending.set(f.key, { reset: true }); }));
    } else if (f.source === "env") {
      items.push(tag("", "From .env"));
    } else {
      const word = (f.labels && f.labels[f.default]) || (f.type === "mode" && App.MODES[f.default] ? App.MODES[f.default][1] : f.default);
      items.push(tag("", f.default ? `Default: ${word}` : "Not set"));
    }
    if ((state.config.waiting || []).includes(f.key)) items.push(tag("restart", "Starts after a restart"));
    else if (f.restart && !f.readonly) items.push(tag("restart", "Needs restart", "Takes effect after the scheduler restarts"));
    if (f.required && !f.is_set && !p) items.push(tag("restart", "Required"));
    return items;
  }

  App.fieldRow = (f) => {
    const line = h("div", { class: "field-meta" });
    const error = h("div", { class: "field-error", id: "e-" + f.key }, state.errors[f.key] || "");
    const row = h("div", { class: "field", id: "row-" + f.key });
    const paint = () => {
      row.classList.toggle("changed", state.pending.has(f.key));
      line.replaceChildren(...meta(f));
    };
    const { el, focus } = control(f, () => {
      if (!state.errors[f.key] && error.textContent) {
        error.textContent = "";
        focus.setAttribute("aria-invalid", "false");
      }
      paint();
      App.syncRows();
      App.changed();
    });
    row.append(
      h("div", {},
        h("label", { class: "field-label", id: "l-" + f.key, for: focus.id === "f-" + f.key ? focus.id : null }, f.label),
        h("div", { class: "field-key" }, f.key),
        f.help ? h("p", { class: "field-help", id: "d-" + f.key }, f.help) : null),
      h("div", { class: "field-control" }, el, line, error));
    paint();
    rows.set(f.key, { row, focus, f });
    return row;
  };

  /** Draw one row again (Undo, Revert, Clear, names have arrived). */
  function redraw(key, focus = true) {
    const old = rows.get(key);
    if (!old) return;
    const row = App.fieldRow(old.f);
    old.row.replaceWith(row);
    App.syncRows();
    App.changed();
    if (focus) rows.get(key).focus.focus({ preventScroll: true });
  }

  /** Put values into fields, as if they had been typed. Nothing is saved. */
  App.fill = (values) => {
    for (const [key, value] of Object.entries(values)) {
      App.setPending(App.field(key), value);
      redraw(key, false);
    }
    App.changed();
  };

  /** A new page: forget the rows of the old one. `blocks` is [[element, [fields]], ...]:
   *  an element hides while none of its fields shows. */
  App.startRows = () => { rows.clear(); watchers = []; };
  App.watchRows = (el, fields) => { watchers.push([el, fields]); };
  App.syncRows = () => {
    if (!state.query) {
      for (const { row, f } of rows.values()) row.hidden = !App.visible(f);
      for (const [el, fields] of watchers) el.hidden = !fields.some(App.visible);
    }
  };

  App.focusField = (key) => {
    const entry = rows.get(key);
    if (!entry) return false;
    entry.focus.focus();
    return true;
  };
})();
