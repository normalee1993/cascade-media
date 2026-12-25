"use strict";

// "What stays and why" on Keeping titles. GET /api/keep:
//   {"mode": "off" | "dry-run" | "on", "open": n,             open = decided, not written yet
//    "counts": {"heart", "star", "hand", "leave_early"},       leave_early = marked, and still in Radarr or Sonarr
//    "preview": [entry], "preview_total": n, "preview_at": time | null,      dry run: what would happen; no time = not looked yet
//    "recent": [entry with "at"],                                            live: the last 20 decisions
//    "held": {"total", "counts": {why: n}, "items": [entry with "why"],      what a brake holds back; why = leaving,
//             "reasons": [sentence], "early": n, "fingerprint"} | null}      hearts or profiles; early = will get leave-early
// entry: {"media", "title", "action", "reason", "effects": [text]}; "held": true = would be held back.
// POST /api/keep/confirm {"fingerprint"} lets go what is held back: {"ok", "message"}. 409 when something else is held by now.
(() => {
  const { h, plural } = App;

  // [dry run, live]. The dry run never says that something happened.
  const ACTIONS = {
    keep: ["Would keep", "Kept"],
    release: ["Would let leave early", "Marked to leave early"],
    end: ["Would stop protecting", "Stopped protecting"],
    profile: ["Would change the quality profile of", "Changed the quality profile of"],
  };
  const HELD = {
    leaving: (n) => `${plural(n, "title", "titles")} would lose ${n === 1 ? "its" : "their"} place:`,
    hearts: (n) => (n === 1 ? "1 title lost its heart together with others:" : `${n} titles lost their hearts at the same time:`),
    profiles: (n) => `${plural(n, "film", "films")} would change ${n === 1 ? "its" : "their"} quality profile:`,
  };

  let told = null;   // {at, ok, text}: the answer to the last button press, shown for a minute

  const name = (entry) => h("strong", {}, entry.title || "Unknown title");

  function numbers(data, dry) {
    const c = { heart: 0, star: 0, hand: 0, leave_early: 0, ...data.counts };
    const kept = c.heart + c.star + c.hand;
    const why = [c.heart && `${c.heart} by a heart`, c.star && `${c.star} by stars`, c.hand && `${c.hand} by a tag you set yourself`].filter(Boolean).join(", ");
    const first = dry ? (kept ? `It counts ${plural(kept, "title", "titles")} to keep: ${why}.` : "It counts no title to keep yet.")
      : kept ? `${plural(kept, "title is", "titles are")} kept: ${why}.` : "No title is kept yet.";
    const leaving = c.leave_early ? ` ${plural(c.leave_early, "title is", "titles are")} marked to leave early.` : "";
    return h("p", { class: "numbers" }, first + leaving);
  }

  function row(entry, dry) {
    const words = ACTIONS[entry.action] || ["Would change", "Changed"];
    const why = [entry.reason, ...(entry.effects || [])].filter(Boolean).join(" · ");
    return h("li", {},
      h("div", {}, h("span", { class: "verb" }, dry ? words[0] : words[1]), " ", name(entry),
        dry && entry.held && h("span", { class: "tag restart" }, "Would wait for your word")),
      h("div", { class: "muted" }, !dry && entry.at ? App.when(entry.at) + (why ? " · " : "") : "", why));
  }

  function heldBack(p) {
    const held = p.data.held;
    if (!held) return null;
    const groups = Object.keys(HELD).filter((why) => held.counts[why]);
    const list = (why) => {
      const shown = held.items.filter((entry) => entry.why === why).slice(0, 20);
      const more = held.counts[why] - shown.length;
      return h("ul", {}, shown.map((entry) => h("li", {}, entry.title || "Unknown title")), more > 0 && h("li", {}, `and ${more} more`));
    };
    return h("div", { class: "hold" },
      h("h3", {}, App.shape("bad"), " Held back to be safe"),
      h("p", {}, ["Nothing was done yet.", ...(held.reasons || [])].join(" ")),
      groups.map((why) => [h("p", {}, HELD[why](held.counts[why])), list(why)]),
      h("div", { class: "actions" }, App.button("keep-confirm", p.busy ? "Letting them go…" : "Let them go", () => confirm(p, held))));
  }

  /** What the question says. `early`: so many of the titles get the tag leave-early. */
  function consequences(titles, early, hearts, films) {
    const others = titles - early;
    return [
      early > 0 && `${others ? `${early} of them` : titles === 1 ? "It" : "They"} ${early === 1 ? "gets" : "get"} the tag leave-early: `
        + `your cleanup tool may remove ${early === 1 ? "it" : "them"} within days.`,
      others > 0 && `${early ? (others === 1 ? "The other one" : "The others") : titles === 1 ? "It" : "They"} ${others === 1 ? "loses its" : "lose their"} protection. `
        + `Your cleanup tool may then remove ${others === 1 ? "it" : "them"} after its normal waiting time.`,
      hearts > 0 && `${titles === 1 ? "If it also has a low star, it" : "Any of them that also has a low star"} gets the tag leave-early and may be removed within days.`,
      films > 0 && `${plural(films, "film changes its", "films change their")} quality profile, which can start new downloads.`,
    ];
  }

  /** `held` is what the button was painted with. The question and the answer are about
   *  that, even if newer data has come in meanwhile; the server compares. */
  async function confirm(p, held) {
    if (p.busy) return;
    const titles = held.counts.leaving + held.counts.hearts, films = held.counts.profiles;
    const sure = await App.ask({
      title: `Let ${titles ? plural(titles, "title", "titles") : plural(films, "film", "films")} go?`,
      body: consequences(titles, held.early, held.counts.hearts, films),
      ok: "Let them go",
      cancel: "Keep holding them",
    });
    if (!sure) return;
    told = null;
    const res = await p.send("/api/keep/confirm", { fingerprint: held.fingerprint });
    const good = res.ok && res.data.ok !== false;
    told = { at: Date.now(), ok: good, text: good ? res.data.message || "They go at the next check, within a minute." : App.problem(res) };
    p.repaint();
    p.load();
  }

  function dryList(data) {
    if (!data.preview_at) {
      return [h("h3", {}, "What it would do now"), h("p", {}, "It has not looked yet. The first list usually appears within a minute.")];
    }
    const entries = data.preview || [];
    const more = Math.max(0, (data.preview_total || 0) - entries.length), rename = data.preview_rename || 0;
    return [
      h("h3", {}, "What it would do now"),
      (entries.length > 0 || rename > 0) && h("p", { class: "muted" }, "Dry run: nothing below has happened.",
        ` List from ${App.when(data.preview_at)}.`),
      entries.length ? h("ul", { class: "log dry" }, entries.map((entry) => row(entry, true)), more > 0 && h("li", { class: "muted" }, `and ${more} more`))
        : !rename && h("p", {}, "Nothing would change right now. Give a title stars in Infuse or a heart in Jellyfin and look again."),
      rename > 0 && h("p", {}, `${App.plural(rename, "kept title", "kept titles")} would get the new name of the tag.`),
    ];
  }

  function liveList(data) {
    const entries = data.recent || [];
    return [
      h("h3", {}, "Last decisions"),
      entries.length ? h("ul", { class: "log" }, entries.map((entry) => row(entry, false)))
        : h("p", {}, "No decisions yet. The next heart or star shows up here."),
    ];
  }

  function switchedOff(data) {
    const left = (data.counts || {}).leave_early || 0;
    return [
      h("p", {}, "This part is off, so stars and removed hearts do nothing."),
      left > 0 && [
        h("p", {}, `${plural(left, "title was", "titles were")} marked leave-early. Those still in Radarr or Sonarr may be removed early. `
          + "This command on the server takes the tag off:"),
        h("pre", { class: "output command" }, "docker exec cascade-media python keep.py undo")],
    ];
  }

  function paint(p) {
    const data = p.data;
    const parts = [];
    if (told && Date.now() - told.at < 60000) parts.push(h("p", { class: told.ok ? "msg-ok" : "msg-err", role: "status" }, told.text));
    if (data.mode === "off") return parts.concat(switchedOff(data));
    const dry = data.mode !== "on";
    parts.push(heldBack(p), numbers(data, dry));
    if (data.open) parts.push(h("p", { class: "muted" }, `${plural(data.open, "decision is", "decisions are")} still being written to Radarr, Sonarr or Jellyfin.`));
    parts.push(dry ? dryList(data) : liveList(data));
    return parts;
  }

  App.panel("keep", {
    title: "What stays and why",
    url: "/api/keep",
    head: (p) => p.data && App.modePill(p.data.mode),
    poll: (data) => (data.mode === "dry-run" && !data.preview_at ? 15000 : 60000),   // the first list of a dry run is about to come
    attention: (data) => Boolean(data.held),
    paint,
  });
})();
