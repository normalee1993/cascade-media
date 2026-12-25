"use strict";

// "Refused and repeated downloads" on Downloads. GET /api/queue:
//   {"mode": "off" | "dry-run" | "on",
//    "stopped": {"at", "count"} | null,                    the brake: since then it only looks
//    "removed": [entry with "at"],                          the last 20
//    "waiting": [entry with "until" | null],                refused, waits for its hour; null = goes at the next check
//    "would_remove": [entry with "at" and "gone"], "would_remove_total": n,    dry run, or after the brake;
//                                                           gone = with "on" it would have left the queue at "at"
//    "saved": {"count", "bytes"}}                           of the last 90 days
// entry: {"app", "title", "release", "reason": "repeat" | "refused", "detail", "size"}
// POST /api/queue/resume lets it go on: {"ok", "message"}.
(() => {
  const { h, plural } = App;
  const WHY = { repeat: (entry) => entry.detail || "imported before", refused: () => "refused, no better than the file you have" };

  let told = null;   // {at, ok, text}: the answer to the last button press, shown for a minute

  const size = (bytes) => (bytes >= 1e12 ? `${(bytes / 1e12).toFixed(1)} TB` : bytes >= 1e9 ? `${(bytes / 1e9).toFixed(1)} GB`
    : `${Math.max(1, Math.round(bytes / 1e6))} MB`);
  const past = (iso) => new Date(iso).getTime() <= Date.now();

  function row(entry, verb, time) {
    const facts = [entry.app, entry.size ? size(entry.size) : "", time].filter(Boolean).join(" · ");
    return h("li", {},
      h("div", {}, h("span", { class: "verb" }, verb), " ", h("strong", {}, entry.title || entry.release || "Unknown title")),
      entry.title && entry.release && h("div", { class: "muted" }, entry.release),
      h("div", { class: "muted", title: entry.detail || null }, [WHY[entry.reason] && WHY[entry.reason](entry), facts].filter(Boolean).join(" · ")));
  }

  const list = (rows, dry) => h("ul", { class: "log" + (dry ? " dry" : "") }, rows);

  function noted(data, title, intro) {
    const entries = data.would_remove || [], more = Math.max(0, (data.would_remove_total || 0) - entries.length);
    return [
      h("h3", {}, title),
      h("p", { class: "muted" }, intro),
      entries.length ? list([entries.map((entry) => row(entry, entry.gone ? "Would have removed" : "Would remove",
        entry.gone ? App.when(entry.at) : `after ${App.when(entry.at)}, if it is still refused`)),
      more > 0 && h("li", { class: "muted" }, `and ${more} more`)], true)
        : h("p", {}, "Nothing so far."),
    ];
  }

  function waiting(data) {
    const entries = data.waiting || [];
    if (!entries.length) return null;
    const time = (entry) => (data.stopped ? "held back" : !entry.until || past(entry.until) ? "goes at the next check" : `goes ${App.when(entry.until)}`);
    return [h("h3", {}, "Waiting"), h("p", { class: "muted" }, "Refused downloads stay for an hour, in case something changes."),
      list(entries.map((entry) => row(entry, "Waits", time(entry))))];
  }

  function removed(data) {
    const entries = data.removed || [];
    return [h("h3", {}, "Last removals"),
      entries.length ? list(entries.map((entry) => row(entry, "Removed", App.when(entry.at))))
        : h("p", {}, "Nothing has been removed yet.")];
  }

  function saved(data) {
    const { count = 0, bytes = 0 } = data.saved || {};
    if (!count) return null;
    return h("p", { class: "numbers" }, `${plural(count, "download", "downloads")} removed in the last 90 days`
      + (bytes ? `, which saved ${size(bytes)} of space.` : "."));
  }

  function brake(p) {
    const stop = p.data.stopped;
    if (!stop) return null;
    return h("div", { class: "hold" },
      h("h3", {}, App.shape("bad"), " Stopped to be safe"),
      h("p", {}, `${plural(stop.count, "download was", "downloads were")} removed within 24 hours, and there was one more to remove. `
        + `That is unusual, so since ${App.when(stop.at)} nothing is removed. If the list below looks right, let it go on.`),
      h("div", { class: "actions" }, App.button("queue-resume", p.busy ? "Letting it go on…" : "Let it go on", () => resume(p))));
  }

  async function resume(p) {
    if (p.busy) return;
    told = null;
    const res = await p.send("/api/queue/resume", {});
    const good = res.ok && res.data.ok !== false;
    told = { at: Date.now(), ok: good, text: good ? res.data.message || "It goes on at the next check." : App.problem(res) };
    p.repaint();
    p.load();
  }

  function paint(p) {
    const data = p.data, parts = [];
    if (told && Date.now() - told.at < 60000) parts.push(h("p", { class: told.ok ? "msg-ok" : "msg-err", role: "status" }, told.text));
    if (data.mode === "off") {
      parts.push(h("p", {}, "This part is off, so repeated and refused downloads stay where they are."));
      return (data.removed || []).length ? parts.concat(saved(data), removed(data)) : parts;
    }
    if (data.mode !== "on") {
      return parts.concat(noted(data, "What it would do", "Dry run: nothing below has happened. The downloads are still handled by Radarr and Sonarr alone."));
    }
    parts.push(brake(p), saved(data));
    if (data.stopped) parts.push(noted(data, "Found since it stopped", "Nothing below was removed."));
    return parts.concat(waiting(data), removed(data));
  }

  App.panel("queue", {
    title: "Refused and repeated downloads",
    url: "/api/queue",
    head: (p) => p.data && (p.data.stopped ? App.pill("bad", "Stopped") : App.modePill(p.data.mode)),
    attention: (data) => Boolean(data.stopped),
    paint,
  });
})();
