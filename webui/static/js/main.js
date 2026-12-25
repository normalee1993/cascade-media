"use strict";

// Wiring and the first load. Always the last script.
(() => {
  const { $, state } = App;

  $("btn-save").addEventListener("click", App.save);
  $("btn-discard").addEventListener("click", App.discard);
  $("btn-test").addEventListener("click", App.testConnections);
  $("btn-restart").addEventListener("click", App.restart);
  $("nav-select").addEventListener("change", (e) => { if (e.target.value) App.go(e.target.value); });
  $("search").addEventListener("input", (e) => { state.query = e.target.value; App.render(); });
  App.wireDialog();

  window.addEventListener("hashchange", () => {   // back and forward buttons
    const id = location.hash.slice(1) || "overview";   // the address the page was opened with
    if (state.config && id !== state.section && state.config.sections.some((section) => section.id === id)) App.go(id);
  });
  window.addEventListener("beforeunload", (e) => { if (state.pending.size) { e.preventDefault(); e.returnValue = ""; } });

  // The logo stays hidden when its file is missing. It is asked for once more here,
  // because its first answer may have come before this script could listen.
  const logo = $("tmdb-logo");
  logo.addEventListener("load", () => { logo.hidden = false; });
  logo.addEventListener("error", () => { logo.hidden = true; });
  logo.src = "/tmdb.svg";

  App.load();
})();
