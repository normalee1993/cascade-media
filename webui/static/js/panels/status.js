"use strict";

// "What is running" on At a glance. GET /api/overview:
//   {"last_poll": {"at", "ok", "seconds"} | null,
//    "last_discovery": {"at", "ok", "seconds", "text"} | null,      ok null = not finished
//    "problems": [{"page", "text"}],
//    "features": [...], "waiting": [...],   as in /api/config, but asked for every minute: another tab
//    "dry_run": true | false}               may have changed something. dry_run: the saved general one
(() => {
  const { h } = App;
  let used = null;   // the answer whose features the page has taken over

  const pageTitle = (id) => { const page = App.state.config.sections.find((section) => section.id === id); return page && page.title; };

  function problems(list) {
    if (!list.length) return null;
    return h("ul", { class: "problems" }, list.map((problem, i) => h("li", {}, App.shape("bad"),
      h("span", {}, problem.text, " ", pageTitle(problem.page) && App.link(`problem-${i}`, `Open ${pageTitle(problem.page)}`, () => App.go(problem.page))))));
  }

  function parts(features) {
    if (!features.length) return null;
    return App.table(["Part", "State", "Setting"], features.map((f) => [
      pageTitle(f.page) ? App.link("part-" + f.id, f.title, () => App.go(f.page)) : f.title,
      App.modePill(f.mode),
      [f.note, f.waiting && h("span", { class: "tag restart" }, "A change starts after a restart")].filter(Boolean),
    ]), "The parts of Cascade Media and whether they are live, in dry run or off");
  }

  function run(label, last, time, none, note = "") {
    if (!last) return h("p", {}, `${label}: ${none}`);
    if (last.ok == null) return h("p", {}, `${label}: started ${time(last.at)}, not finished yet.`);
    const why = last.text ? " " + last.text.replace(/[^.!?]$/, "$&.") : "";
    const took = last.seconds == null ? "" : `, took ${App.duration(last.seconds)}`;
    if (last.ok) return h("p", {}, `${label}: ${time(last.at)}${took}.${why}${note}`);
    return h("p", { class: "msg-err" }, App.shape("bad"), ` ${label}: ${time(last.at)}, and it failed.${why}${note}`);
  }

  function runs(data) {
    const minutes = App.savedValue("RUN_INTERVAL_MINUTES") || "15";
    const first = `The first one starts within ${minutes === "1" ? "1 minute" : minutes + " minutes"}.`;
    if (!data.last_poll && !data.last_discovery) return h("p", {}, "No run since the last restart. " + first);
    const search = App.feature("discovery");
    const unlisted = search && search.mode === "dry-run" ? " Searches in dry run are not listed here." : "";
    return [
      run("Last check of your library", data.last_poll, App.ago, "none since the last restart. " + first),
      run("Last search for new titles", data.last_discovery, App.when, search && search.mode === "off" ? "none, the nightly search is off." : "none yet." + unlisted,
        unlisted),
    ];
  }

  App.panel("status", {
    title: "What is running",
    url: "/api/overview",
    poll: () => 60000,
    attention: (data) => (data.problems || []).length > 0,
    paint: (p) => {
      if (p.data !== used) {   // a second look at an old answer must not undo what a save has brought
        used = p.data;
        if (used.features) App.useNews(used);
      }
      return [problems(p.data.problems || []), parts(App.state.config.features || []), h("div", { class: "runs" }, runs(p.data))];
    },
  });
})();
