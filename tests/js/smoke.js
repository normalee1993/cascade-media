
// The settings page in the stub browser of dom.js. tests/webui_fixtures.py puts
// FIXTURES (what the real routes answer), PAGE (index.html), SCRIPTS and NAMES
// (invented titles, see tests/demo_data.py) in front of this file.

const TRAKT = "Cascade Media uses Trakt but is not endorsed or certified by Trakt";
const TMDB = "This product uses the TMDB API but is not endorsed or certified by TMDB.";
const SAYS = { on: "Live. It changes things by itself.", "dry-run": "Dry run. It only lists what it would do. Nothing is changed.", off: "Off. It does nothing." };
const WORD = { on: "Live", "dry-run": "Dry run", off: "Off" };
const DOWN = new Error("connection lost");

let count = 0;
const bad = [];
function check(what, ok, detail) {
  count += 1;
  if (!ok) bad.push(what + (detail === undefined ? "" : `\n      ${String(detail).slice(0, 400)}`));
  return !!ok;
}
const copy = (value) => JSON.parse(JSON.stringify(value));
const config = (scene) => copy(FIXTURES[scene]["/api/config"][1]);
const section = (cfg, id) => cfg.sections.find((s) => s.id === id);
const fieldOf = (cfg, key) => cfg.sections.flatMap((s) => s.fields).find((f) => f.key === key);

/** Answers like the server: a scene from Python, `more` on top. A value in
 *  `more` is an answer or a function of the request. */
function server(scene, more = {}) {
  const answers = { ...copy(FIXTURES[scene]), ...more }, overview = answers["/api/overview"];
  const answer = (request) => {
    // The real server says the same in both; a test may change only the settings.
    if (request.path === "/api/overview" && overview === answers["/api/overview"] && Array.isArray(overview) && Array.isArray(answers["/api/config"])) {
      const [status, now] = answers["/api/config"], field = status === 200 && fieldOf(now, "DRY_RUN");
      if (field) Object.assign(overview[1], { waiting: now.waiting, features: now.features, dry_run: String(field.value || field.default).toLowerCase() === "true" });
    }
    let found = answers[request.method === "GET" ? request.path : "POST " + request.path];
    if (typeof found === "function") found = found(request);
    if (found) return found;
    if (request.method === "POST" && request.path === "/api/config") {
      const [, now] = answers["/api/config"], next = copy(now);
      for (const [key, value] of Object.entries(request.body.set || {})) {
        const field = fieldOf(next, key);
        Object.assign(field, { source: "gui", is_set: value !== "", value: field.type === "secret" ? "" : value });
      }
      answers["/api/config"] = [200, next];
      return [200, { changed: Object.keys(request.body.set || {}), config: next }];
    }
    return [404, { error: "not found" }];
  };
  answer.answers = answers;
  return answer;
}

async function open(answer, scripts = SCRIPTS) {
  const b = new Browser(PAGE, scripts, answer);
  await b.settle();
  return b;
}
const posts = (b, path) => b.requests.filter((r) => r.method === "POST" && (!path || r.path === path));
const main = (b) => b.$("main") || b.document.body;
const seen = (b) => b.text(main(b));
const menu = (b) => b.$("#nav-select");
const go = (b, id) => b.choose(menu(b), id);
const dialog = (b) => b.all("dialog").find((d) => d.open) || null;
const goAhead = (b) => { const all = dialog(b).querySelectorAll("button").filter(isShown); return all.filter((x) => !/^(cancel|keep holding them|close|no|not now|keep them)\b/i.test(b.text(x))).pop(); };
const back = (b) => b.button(/^(cancel|keep holding them|close|no|not now|keep them)\b/i, dialog(b));
const saveBarOpen = (b) => { const bar = b.$("#savebar"); return !!bar && isShown(bar) && !!b.button(/^save/i, bar); };
const save = async (b) => { const before = posts(b, "/api/config").length; await b.press(b.$("#btn-save")); return posts(b, "/api/config").slice(before).map((r) => r.body); };
const control = (b, key) => b.document.getElementById("f-" + key);

/** The words of the page itself, without the names and explanations of settings. */
function ownWords(b, cfg) {
  const given = new Set(cfg.sections.flatMap((s) => [s.title, s.intro, ...s.fields.flatMap((f) => [f.label, f.help, f.group, ...Object.values(f.labels || {})])]));
  return b.pieces(main(b)).filter((p) => !given.has(p.text) && p.el.localName !== "option").map((p) => p.text).join(" \n ");
}

function noNonsense(b, where) {
  const nonsense = /\bundefined\b|\bNaN\b|\[object|Invalid Date|\bnull\b/;
  for (const { text } of b.pieces(b.document.body, true)) check(`${where}: no nonsense in the text`, !nonsense.test(text), text);
  for (const el of b.all("*")) {
    for (const [name, value] of el._attributes) check(`${where}: no nonsense in ${name}`, !nonsense.test(value), value);
  }
  check(`${where}: the title of the tab`, !nonsense.test(b.document.title));
}

/** What someone with a screen reader or a keyboard needs. */
function namesAndIds(b, where) {
  const ids = b.all("[id]").map((e) => e.id);
  check(`${where}: every id once`, new Set(ids).size === ids.length, ids.filter((id, i) => ids.indexOf(id) !== i));
  for (const el of b.all("input, select, textarea, button, a[href]").filter(isShown)) {
    const named = el.getAttribute("aria-label") || el.hasAttribute("aria-labelledby") || b.text(el, true) || el.labels.some((l) => b.text(l, true)) || el.title;
    check(`${where}: a name for ${el.localName}#${el.id}`, (el.localName === "select" ? el.getAttribute("aria-label") || el.hasAttribute("aria-labelledby") || el.labels.length : named));
  }
  for (const name of ["aria-labelledby", "aria-describedby", "for"]) {
    for (const el of b.all(`[${name}]`)) {
      for (const id of el.getAttribute(name).split(/\s+/)) check(`${where}: ${name}="${id}" points to something`, ids.includes(id));
    }
  }
  for (const el of b.all(".pill")) check(`${where}: a pill says something`, /[A-Za-z]{2}/.test(b.text(el, true)));
}

// ---------------------------------------------------------------------- tests
const tests = {
  async "every page opens"() {
    for (const scene of ["empty", "demo", "live", "off"]) {
      const cfg = config(scene), b = await open(server(scene));
      if (!check(`${scene}: the page has a menu`, menu(b))) return;
      const choices = menu(b).options.map((o) => o.value);
      check(`${scene}: every page is in the menu`, choices.join() === cfg.sections.map((s) => s.id).join(), choices);
      const groups = menu(b).querySelectorAll("optgroup").map((g) => g.label);
      check(`${scene}: the menu has the groups`, groups.join() === cfg.groups.map((g) => g.title || g[1]).join(), groups);
      const dry = cfg.features.some((f) => f.global);
      for (const page of cfg.sections) {
        const where = `${scene}/${page.id}`;
        await go(b, page.id);
        const text = seen(b), h1 = b.$("h1");
        check(`${where}: the heading`, b.text(h1) === page.title, b.text(h1));
        check(`${where}: the tab is named after the page`, b.document.title.includes(page.title) && b.document.title.includes("Cascade Media"), b.document.title);
        check(`${where}: the focus goes to the heading`, h1.contains(b.document.activeElement), b.document.activeElement.localName);
        const all = b.text(main(b), true);
        for (const field of page.fields) check(`${where}: ${field.key} is there`, all.includes(field.label));
        for (const part of cfg.features.filter((f) => f.page === page.id)) {
          check(`${where}: says whether "${part.id}" is live`, text.includes(SAYS[part.mode]), text);
          check(`${where}: names the part "${part.id}"`, text.includes(part.title));
        }
        const whole = b.text();
        check(`${where}: Trakt's notice`, whole.includes(TRAKT));
        check(`${where}: TMDB's notice`, whole.includes(TMDB));
        check(`${where}: the version`, whole.includes(cfg.version));
        check(`${where}: ${dry ? "a" : "no"} bar for the general dry run`, /Dry run is on for everything/i.test(whole) === dry);
        check(`${where}: nothing to save yet`, !saveBarOpen(b));
        noNonsense(b, where);
        namesAndIds(b, where);
      }
      check(`${scene}: opening pages changes nothing`, posts(b).length === 0);
      check(`${scene}: only the panels of open pages are asked for`, b.requests.every((r) => FIXTURES[scene][r.path]));
      check(`${scene}: no script error`, !b.errors.length, b.errors[0]);
    }
  },

  async "panels wait until their page is open"() {
    const b = await open(server("demo"));
    const asked = (path) => b.requests.filter((r) => r.path === path).length;
    check("at the start: Trakt, for the sign in the menu", asked("/api/trakt") > 0);
    check("at the start: not the other panels", asked("/api/keep") === 0);
    await go(b, "favorites");
    check("the panel of an open page is asked for", asked("/api/keep") === 1, asked("/api/keep"));
  },

  async "the menu shows what only pretends"() {
    for (const scene of ["demo", "live"]) {
      const cfg = config(scene), b = await open(server(scene));
      for (const page of cfg.sections) {
        const dry = cfg.features.some((f) => f.page === page.id && f.mode === "dry-run");
        const option = menu(b).options.find((o) => o.value === page.id);
        const entry = b.all("#nav button, #nav a").find((e) => b.text(e, true).includes(page.title));
        check(`${scene}: "${page.title}" is in the side menu`, entry);
        check(`${scene}: dry run beside "${page.title}" on a phone`, /dry run/i.test(b.text(option, true)) === dry, b.text(option, true));
        check(`${scene}: dry run beside "${page.title}"`, entry && /dry run/i.test(b.text(entry, true)) === dry);
      }
      await b.press(b.all("#nav button, #nav a").find((e) => b.text(e, true).includes("Alerts")));
      check(`${scene}: the side menu opens a page`, b.text(b.$("h1")) === "Alerts");
      check(`${scene}: both menus agree`, menu(b).value === "alerts", menu(b).value);
    }
  },

  async "at a glance"() {
    let b = await open(server("empty"));
    await go(b, "overview");
    check("empty: says when the first run starts", seen(b).includes("No run since the last restart. The first one starts within 15 minutes."), seen(b));
    for (const scene of ["demo", "live"]) {
      const cfg = config(scene);
      b = await open(server(scene));
      await go(b, "overview");
      const rows = b.all("tr, li, .row").map((r) => b.text(r));
      for (const part of cfg.features) {
        check(`${scene}: "${part.title}" is ${part.mode} at a glance`, rows.some((r) => r.includes(part.title) && r.includes(WORD[part.mode])), rows.join(" / "));
      }
      for (const problem of FIXTURES[scene]["/api/overview"][1].problems) check(`${scene}: the problem is shown`, seen(b).includes(problem.text));
      check(`${scene}: no word about a missing run`, !seen(b).includes("No run since"));
    }
    const title = config("live").features.find((f) => f.id === "imports").title;
    const link = b.button(new RegExp(title), main(b)) || b.all("tr, li, .row").filter((r) => b.text(r).includes(title)).flatMap((r) => r.querySelectorAll("button, a[href]"))[0];
    if (check("a part leads to its page", link)) {
      await b.press(link);
      check("and that page opens", b.text(b.$("h1")) === "Downloads", b.text(b.$("h1")));
    }
  },

  async "at a glance follows other windows"() {
    const answer = server("live"), b = await open(answer);
    await go(b, "overview");
    const table = () => b.text(b.$("table"));
    check("live at first", table().includes("Live") && !table().includes("Dry run"), table());
    const [, news] = copy(FIXTURES.live["/api/overview"]);
    for (const part of news.features) part.mode = "dry-run";
    news.last_discovery = { ...news.last_discovery, ok: false, text: "it took too long and was stopped" };
    answer.answers["/api/overview"] = [200, news];
    await b.tick(61000);
    check("no bar claims a general dry run", !/Dry run is on for everything/.test(b.text(b.$("#notices"))), b.text(b.$("#notices")));
    check("the table says what is true now", table().includes("Dry run") && !table().includes("Live"), table());
    check("so does the menu", menu(b).options.some((o) => /dry run/.test(b.text(o, true))));
    check("a search that failed", /Last search for new titles: .*and it failed\. it took too long/.test(seen(b)), seen(b));
    check("a dry run is not listed", seen(b).includes("was stopped. Searches in dry run are not listed here."), seen(b));
    news.last_discovery = null;
    await b.tick(61000);
    check("none yet, and why", seen(b).includes("Last search for new titles: none yet. Searches in dry run are not listed here."), seen(b));
    // Somebody switches the general dry run on, and off again, in another window.
    const theirs = answer.answers["/api/config"][1];
    const tell = async (on, waiting) => {
      for (const part of news.features) Object.assign(part, { mode: on ? "dry-run" : "on", global: on });
      Object.assign(news, { dry_run: on, waiting });
      Object.assign(theirs, { features: copy(news.features), waiting });
      fieldOf(theirs, "DRY_RUN").value = String(on);
      await b.tick(61000);
    };
    await tell(true, ["DRY_RUN"]);
    check("the bar comes", /You switched on Dry run for everything\. Some parts keep working live/.test(b.text(b.$("#notices"))), b.text(b.$("#notices")));
    await tell(true, []);
    check("the bar after the restart", /Dry run is on for everything\. Nothing is requested/.test(b.text(b.$("#notices"))), b.text(b.$("#notices")));
    // The switch itself has to say the same, or "Change this" would open one that is off.
    await b.press(b.$("#dry-change"));
    check("the switch is on too", control(b, "DRY_RUN").checked === true);
    await go(b, "overview");
    await tell(false, []);
    check("the bar goes with the dry run", !/Dry run/.test(b.text(b.$("#notices"))), b.text(b.$("#notices")));
    for (const part of news.features) part.mode = "dry-run";
    await b.tick(61000);
    // A save brings newer facts than the answer that is already there.
    answer.answers["/api/overview"] = DOWN;
    await go(b, "scheduler");
    await b.type(control(b, "RUN_INTERVAL_MINUTES"), "20");
    await go(b, "overview");
    await save(b);
    check("an old answer does not come back", table().includes("Dry run") || table().includes("Live"));
    check("the menu has the newer facts", !menu(b).options.some((o) => /dry run/.test(b.text(o, true))), menu(b).options.map((o) => b.text(o, true)));
    check("no script error", !b.errors.length, b.errors[0]);
    const real = await open(server("live"));
    await go(real, "overview");
    check("live: no word about dry runs", !/Searches in dry run/.test(seen(real)));
  },

  async "how the last check went"() {
    const answer = server("live"), [, news] = copy(FIXTURES.live["/api/overview"]), b = await open(answer);
    answer.answers["/api/overview"] = () => [200, copy(news)];
    await go(b, "overview");
    const line = () => b.all(".runs p").find((p) => b.text(p).includes("Last check of your library"));
    for (const [ok, says, red] of [[false, /: just now, and it failed\.$/, true], [null, /: started just now, not finished yet\.$/, false], [true, /: just now, took 2 seconds\.$/, false]]) {
      news.last_poll = { at: new Date(b.now + 60000).toISOString(), ok, seconds: ok === null ? null : 2 };
      await b.tick(60000);
      check(`ok is ${ok}: what it says`, says.test(b.text(line())), b.text(line()));
      check(`ok is ${ok}: ${red ? "" : "not "}marked as a fault`, line().classList.contains("msg-err") === red, line().className);
    }
  },

  async "the strip follows other windows"() {
    // No part has its home on this page yet. The strip has to follow the news all the same.
    const cfg = config("live"), [, news] = copy(FIXTURES.live["/api/overview"]), part = (list, id) => list.find((f) => f.id === id);
    for (const list of [cfg.features, news.features]) part(list, "imports").page = "overview";
    const b = await open(server("live", { "/api/config": [200, cfg], "/api/overview": () => [200, copy(news)] })), strip = () => b.text(b.$("#strip"));
    await go(b, "overview");
    check("live at first", strip().includes(SAYS.on), strip());
    for (const mode of ["dry-run", "off"]) {
      part(news.features, "imports").mode = mode;
      await b.tick(61000);
      check(`${mode} in another window`, strip().includes(SAYS[mode]) && !strip().includes(SAYS.on), strip());
    }
    part(news.features, "keep").mode = "dry-run";
    await b.tick(61000);
    await go(b, "favorites");
    check("and so does the next page", strip().includes(SAYS["dry-run"]), strip());
  },

  async "dry run and live never look alike"() {
    let b = await open(server("demo"));
    await go(b, "favorites");
    let text = ownWords(b, config("demo"));
    check("dry run: what it would keep", /Would keep/.test(text) && text.includes(NAMES.WOULD_KEEP), text);
    for (const name of [NAMES.WOULD_LEAVE, NAMES.WOULD_BE_HELD, NAMES.WOULD_MOVE]) check(`dry run: lists ${name}`, text.includes(name));
    check("dry run: says that nothing happened", text.includes("Dry run: nothing below has happened."));
    check("dry run: no word that sounds like it was done", !/\b(Kept|Removed|Moved|Released|Let go|Marked|Changed|Stopped)\b/.test(text), text);
    const waits = b.all(".log li").filter((li) => b.text(li).includes("Would wait for your word"));
    check("dry run: says what a brake would hold", waits.length === 1 && b.text(waits[0]).includes(NAMES.WOULD_BE_HELD), waits.map((li) => b.text(li)));
    check("dry run: no decision of an earlier time", !text.includes(NAMES.KEPT));

    b = await open(server("live"));
    await go(b, "favorites");
    text = ownWords(b, config("live"));
    check("live: what it kept", /Kept/.test(text) && text.includes(NAMES.KEPT), text);
    check("live: nothing that sounds like a plan", !/\bWould\b|has happened/.test(text), text);
    check("live: only the newest decisions", !text.includes(NAMES.OLDEST));
    for (const name of [...NAMES.HELD, NAMES.HEART_GONE, NAMES.PROFILE_HELD]) check(`live: shows that ${name} is held back`, text.includes(name));

    b = await open(server("off"));
    await go(b, "favorites");
    text = ownWords(b, config("off"));
    check("off: how many titles still carry the tag", /\b3\b/.test(text) && text.includes("leave-early"), text);
    check("off: how to take it off", text.includes("keep.py undo"));
    check("off: does not claim to know that they are still there", /3 titles were marked leave-early/.test(text) && !/still carr/.test(text), text);

    b = await open(server("empty"));
    await go(b, "favorites");
    check("never used: no talk about left-over tags", !seen(b).includes("keep.py undo"));
  },

  async "downloads: dry run, live and off"() {
    let b = await open(server("demo"));
    await go(b, "downloads");
    let text = ownWords(b, config("demo"));
    check("dry run: what it would have removed", text.includes("Would have removed") && text.includes(NAMES.WOULD_REMOVE), text);
    check("dry run: what still has time", text.includes("Would remove") && /after today|after tomorrow|after \d/.test(text), text);
    check("dry run: says that nothing happened", text.includes("nothing below has happened"));
    check("dry run: no word that sounds like it was done", !/\b(Removed|Waits|saved)\b/.test(text), text);

    const answer = server("live", { "POST /api/queue/resume": () => { answer.answers["/api/queue"] = copy(FIXTURES.resumed["/api/queue"]); return copy(FIXTURES.resumed["/api/queue/resume"]); } });
    b = await open(answer);
    await go(b, "downloads");
    text = ownWords(b, config("live"));
    check("live: what was removed", text.includes("Removed") && text.includes(NAMES.REPEATED), text);
    check("live: only the newest removals", !text.includes(NAMES.OLD_REPEAT));
    check("live: the space", text.includes("21 downloads removed in the last 90 days, which saved 84.0 GB of space."), text);
    check("stopped: says so", text.includes("Stopped to be safe") && text.includes("5 downloads were removed within 24 hours"), text);
    check("stopped: what waits is held back", text.includes(NAMES.REFUSED) && text.includes("held back"));
    check("stopped: what it found since", text.includes(NAMES.SINCE_STOPPED) && !text.includes(NAMES.WOULD_REMOVE));
    const button = () => b.button(/let it go on/i, main(b));
    if (!check("there is a button", button())) return;
    await b.press(button());
    await b.tick(1000);
    check("it is sent once", posts(b).length === 1 && posts(b)[0].path === "/api/queue/resume", JSON.stringify(posts(b)));
    text = ownWords(b, config("live"));
    check("afterwards it goes on", !button() && !text.includes("Stopped to be safe") && text.includes("goes on at the next check"), text);
    check("and the waiting one has its time", /goes (today|tomorrow|\d)/.test(text), text);
    check("no plan is left", !/\bWould\b/.test(text), text);
    noNonsense(b, "after going on");

    b = await open(server("off"));
    await go(b, "downloads");
    text = ownWords(b, config("off"));
    check("off: says so", text.includes("This part is off") && !b.button(/let it go on/i, main(b)), text);
    b = await open(server("empty"));
    await go(b, "downloads");
    check("never used: no list", !seen(b).includes("Last removals"));
  },

  async "a dry run that has not looked yet"() {
    const fresh = { ...copy(FIXTURES.demo["/api/keep"][1]), preview: [], preview_total: 0, preview_at: null };
    const answer = server("demo", { "/api/keep": [200, fresh] }), b = await open(answer);
    await go(b, "favorites");
    check("says so", /has not looked yet/.test(seen(b)) && !/Nothing would change/.test(seen(b)), seen(b));
    answer.answers["/api/keep"] = copy(FIXTURES.demo["/api/keep"]);
    await b.tick(16000);
    check("the list appears by itself", seen(b).includes(NAMES.WOULD_KEEP) && !/has not looked yet/.test(seen(b)));
    answer.answers["/api/keep"] = [200, { ...fresh, preview_at: new Date().toISOString() }];
    await b.tick(61000);
    answer.answers["/api/keep"] = [200, { ...fresh, preview_at: new Date().toISOString(), preview_rename: 5 }];
    await b.tick(61000);
    check("a new name of the tag is a change", seen(b).includes("5 kept titles would get the new name of the tag.") && !/Nothing would change/.test(seen(b)), seen(b));
    answer.answers["/api/keep"] = [200, { ...fresh, preview_at: new Date().toISOString() }];
    await b.tick(61000);
    check("it looked and found nothing", /Nothing would change right now/.test(seen(b)) && !/has not looked yet/.test(seen(b)), seen(b));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "how new the list of kept titles is"() {
    const answer = server("live"), b = await open(answer), older = () => /What you see here is older\./.test(seen(b));
    await go(b, "favorites");
    check("fresh at first", !older() && !/being written/.test(seen(b)), seen(b));
    answer.answers["/api/keep"] = DOWN;
    await b.tick(61000);
    check("a list that can't be read again is called older", older() && seen(b).includes("didn't answer") && seen(b).includes(NAMES.KEPT), seen(b));
    for (const [left, says] of [[1, "1 decision is still being written to"], [4, "4 decisions are still being written to"]]) {
      answer.answers["/api/keep"] = [200, { ...copy(FIXTURES.live["/api/keep"][1]), open: left }];
      await b.tick(61000);
      check(`${left} not written yet`, seen(b).includes(says), seen(b));
      check("a new list is not called older", !older(), seen(b));
    }
    for (const [scene, word] of [["live", "Live"], ["demo", "Dry run"], ["off", "Off"]]) {
      const other = await open(server(scene));
      await go(other, "favorites");
      const sign = other.all("#panel-keep .panel-head .pill").map((p) => other.text(p)).join();
      check(`${scene}: the sign beside the heading`, sign === word, sign);
    }
    const never = await open(server("live", { "/api/keep": DOWN }));
    await go(never, "favorites");
    check("without any list nothing is called older", seen(never).includes("didn't answer") && !/is older/.test(seen(never)), seen(never));
  },

  async "what the question says"() {
    const ask = async (counts, early, more = {}) => {
      const [, live] = copy(FIXTURES.live["/api/keep"]);
      Object.assign(live.held, { counts: { leaving: 0, hearts: 0, profiles: 0, ...counts }, early, ...more });
      const b = await open(server("live", { "/api/keep": [200, live] }));
      await go(b, "favorites");
      const page = seen(b);
      await b.press(b.button(/let them go/i, main(b)));
      return { page, title: b.text(dialog(b).querySelector("h2")), text: b.text(dialog(b)) };
    };
    const SOON = /within days/, LATER = /normal waiting time/;
    let q = await ask({ leaving: 3, hearts: 2, profiles: 11 }, 3);
    check("how many titles", q.title === "Let 5 titles go?", q.title);
    check("which of them go soon", q.text.includes("3 of them get the tag leave-early: your cleanup tool may remove them within days."), q.text);
    check("and what happens to the others", q.text.includes("The others lose their protection.") && LATER.test(q.text), q.text);
    check("how many films", q.text.includes("11 films change their quality profile"), q.text);
    q = await ask({ leaving: 2 }, 2);
    check("all go soon", q.title === "Let 2 titles go?" && /They get the tag leave-early/.test(q.text) && SOON.test(q.text) && !LATER.test(q.text) && !/film/.test(q.text), q.text);
    q = await ask({ leaving: 1 }, 1);
    check("a single one", q.title === "Let 1 title go?" && q.text.includes("It gets the tag leave-early: your cleanup tool may remove it within days."), q.text);
    q = await ask({ hearts: 2 }, 0);
    check("none goes soon for sure", /They lose their protection/.test(q.text) && LATER.test(q.text) && !/They get the tag/.test(q.text), q.text);
    check("unless it has a low star as well", q.text.includes("Any of them that also has a low star gets the tag leave-early and may be removed within days."), q.text);
    q = await ask({ hearts: 1 }, 0);
    check("the same for a single one", q.text.includes("If it also has a low star, it gets the tag leave-early"), q.text);
    q = await ask({ profiles: 1 }, 0);
    check("only a film", q.title === "Let 1 film go?" && q.text.includes("1 film changes its quality profile") && !/protection/.test(q.text), q.text);
    q = await ask({ leaving: 30 }, 30, { reasons: ["Radarr looks like a fault.", "Check it first."] });
    check("why it is held back", q.page.includes("Radarr looks like a fault. Check it first.") && !/If you expected this/.test(q.page), q.page);
    check("how many are not listed", q.page.includes(`and ${30 - NAMES.HELD.length} more`), q.page);
  },

  async "only what was shown is let go"() {
    const [, live] = copy(FIXTURES.live["/api/keep"]), shown = live.held.fingerprint, later = copy(live);
    later.held.fingerprint = "something else";
    later.held.counts.leaving = 43;
    check("the server sends what to compare", typeof shown === "string" && shown.length >= 8, shown);
    let now = live;
    const answer = server("live", { "/api/keep": () => [200, copy(now)], "POST /api/keep/confirm": (r) => (r.body.fingerprint === now.held.fingerprint
      ? [200, { ok: true, message: "Done." }] : [409, { error: "What is held back has changed." }]) });
    const b = await open(answer);
    await go(b, "favorites");
    await b.press(b.button(/let them go/i, main(b)));
    now = later;
    await b.tick(61000);   // the page reads again while the question is open
    check("newer numbers are on the page", /43 titles would lose/.test(seen(b)), seen(b));
    check("the question stays as it was", b.text(dialog(b)).includes("Let 5 titles go?"), b.text(dialog(b)));
    await b.press(goAhead(b));
    check("the answer is about what was shown", posts(b).length === 1 && posts(b)[0].body.fingerprint === shown, JSON.stringify(posts(b)));
    check("a refusal is shown as one", b.all(".msg-err").some((e) => b.text(e) === "What is held back has changed.") && !b.all(".msg-ok").length, seen(b));
    check("and the button is still there", b.button(/let them go/i, main(b)));
    await b.press(b.button(/let them go/i, main(b)));
    check("the next question has the new number", b.text(dialog(b)).includes("Let 45 titles go?"), b.text(dialog(b)));
    await b.press(goAhead(b));
    check("and works", posts(b)[1].body.fingerprint === "something else" && b.all(".msg-ok").some((e) => b.text(e) === "Done."), JSON.stringify(posts(b)));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "let them go asks first"() {
    const answer = server("live", { "POST /api/keep/confirm": () => { answer.answers["/api/keep"] = copy(FIXTURES.confirmed["/api/keep"]); return copy(FIXTURES.confirmed["/api/keep/confirm"]); } });
    const b = await open(answer);
    await go(b, "favorites");
    const button = () => b.button(/let them go/i, main(b));
    if (!check("there is a button", button())) return;
    await b.press(button());
    if (!check("it opens a dialog", dialog(b))) return;
    check("the dialog has a name", dialog(b).hasAttribute("aria-label") || dialog(b).hasAttribute("aria-labelledby"));
    check("the focus is in the dialog", dialog(b).contains(b.document.activeElement));
    await b.escape();
    check("Escape closes it", !dialog(b));
    check("and nothing was sent", posts(b).length === 0);
    check("the focus is back on the button", b.document.activeElement === button());
    await b.press(button());
    await b.press(back(b));
    check("Cancel sends nothing either", !dialog(b) && posts(b).length === 0);
    await b.press(button());
    await b.press(goAhead(b));
    await b.tick(1000);
    check("only the answer sends it, once", posts(b).length === 1 && posts(b)[0].path === "/api/keep/confirm", JSON.stringify(posts(b)));
    if (dialog(b)) await b.press(back(b) || goAhead(b));
    check("afterwards the button is gone", !button());
    noNonsense(b, "after letting go");
    for (const scene of ["demo", "off", "empty"]) {
      const other = await open(server(scene));
      await go(other, "favorites");
      check(`${scene}: no such button`, !other.button(/let them go/i, main(other)));
    }
  },

  async "let them go is sent once"() {
    let done = null;
    const b = await open(server("live", { "POST /api/keep/confirm": () => new Promise((go) => { done = go; }) }));
    await go(b, "favorites");
    const button = () => b.$("#keep-confirm");
    await b.press(button());
    const yes = goAhead(b);
    yes.click();
    yes.click();   // a double click
    await b.settle();
    check("a double click is one answer", posts(b).length === 1, JSON.stringify(posts(b)));
    check("the button says that it is on its way", b.text(button()) === "Letting them go…", b.text(button()));
    await b.press(button());
    check("and does not ask a second time", !dialog(b), dialog(b) && b.text(dialog(b)));
    if (dialog(b)) await b.press(goAhead(b));
    check("one request in all", posts(b).length === 1, JSON.stringify(posts(b)));
    done([200, { ok: true, message: "Done." }]);
    const told = () => b.all(".msg-ok").some((e) => b.text(e) === "Done.");
    await b.tick(40000);
    await go(b, "alerts");
    await go(b, "favorites");
    check("the answer is there for a while", told(), seen(b));
    await b.tick(61000);
    check("and goes by itself", !told(), seen(b));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "a panel that fails says so"() {
    const names = { overview: "/api/overview", favorites: "/api/keep", trakt: "/api/trakt", downloads: "/api/queue" };
    for (const [page, path] of Object.entries(names)) {
      for (const [how, failure, says] of [["error", [500, { error: "Something went wrong on the server." }], "Something went wrong on the server."],
        ["lost", DOWN, "didn't answer"], ["no text", [502, null], "502"]]) {
        const where = `${page}, ${how}`, answer = server("demo", { [path]: () => failure }), b = await open(answer);
        await go(b, page);
        check(`${where}: the reason`, seen(b).includes(says), seen(b).slice(0, 300));
        for (const field of section(config("demo"), page).fields.filter((f) => !f.advanced)) check(`${where}: ${field.key} still works`, seen(b).includes(field.label));
        noNonsense(b, where);
        const again = b.button(/try again/i, main(b));
        if (!check(`${where}: Try again`, again)) continue;
        answer.answers[path] = copy(FIXTURES.demo[path]);
        await b.press(again);
        check(`${where}: and then it works`, !b.button(/try again/i, main(b)) && !seen(b).includes(says));
        check(`${where}: no script error`, !b.errors.length, b.errors[0]);
      }
    }
  },

  async "names that can't be read"() {
    const lost = { "/api/lookup/people": () => [502, { error: "Jellyfin didn't answer. Check it under Connections." }], "/api/lookup/profiles": () => DOWN };
    const b = await open(server("demo", lost));
    await go(b, "favorites");
    for (const [key, text] of [["FAVORITES_JELLYFIN_USER_IDS", NAMES.ANNA], ["FAVORITES_TO_PROFILE", NAMES.PROFILES[1]]]) {
      const el = control(b, key);
      if (!check(`${key}: a plain text field with the saved value`, el && el.localName === "input" && el.value === text && !el._off, el && el.localName)) continue;
      await b.type(el, "typed-by-hand");
      check(`${key}: can be typed`, control(b, key).value === "typed-by-hand" && saveBarOpen(b));
    }
    const [sent] = await save(b);
    check("typed names are saved", sent && sent.set.FAVORITES_JELLYFIN_USER_IDS === "typed-by-hand" && sent.set.FAVORITES_TO_PROFILE === "typed-by-hand", JSON.stringify(sent));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "names that come late"() {
    let waiting = [];
    const answer = server("demo", { "/api/lookup/profiles": () => new Promise((done) => waiting.push(done)) }), b = await open(answer);
    const from = () => control(b, "FAVORITES_FROM_PROFILE"), to = () => control(b, "FAVORITES_TO_PROFILE");
    const arrive = async () => { waiting.forEach((done) => done(copy(FIXTURES.demo["/api/lookup/profiles"]))); waiting = []; await b.settle(); };
    await go(b, "favorites");
    const typing = to();
    await b.type(typing, "Example S");
    check("a text field until they are there", typing.localName === "input" && from().localName === "input");
    await arrive();
    check("the field someone types in is left alone", to() === typing && typing.value === "Example S" && b.document.activeElement === typing, b.document.activeElement.id);
    check("and no longer says that it loads", !/Loading the names/.test(seen(b)), seen(b));
    check("the other field has the list", from().localName === "select", from().localName);
    await go(b, "alerts");
    await go(b, "favorites");
    check("later this one has it too", to().localName === "select" && to().value === "Example S" && saveBarOpen(b), to().localName);

    const c = await open(answer);
    await go(c, "favorites");
    control(c, "FAVORITES_TO_PROFILE").focus();
    c.$("#search").focus();
    await arrive();
    check("a field that was left before gets the list at once", control(c, "FAVORITES_TO_PROFILE").localName === "select");
    check("without taking the focus", c.document.activeElement === c.$("#search"), c.document.activeElement.id);
  },

  async "names are asked for again"() {
    for (const [how, failure] of [["error", [502, { error: "Jellyfin didn't answer." }]], ["lost", DOWN], ["empty", [200, { items: [] }]]]) {
      const answer = server("demo", { "/api/lookup/people": () => failure, "/api/lookup/profiles": () => failure }), b = await open(answer);
      const asked = () => b.requests.filter((r) => r.path.startsWith("/api/lookup/")).length;
      await go(b, "favorites");
      await b.tick(10000);
      check(`${how}: not again and again`, asked() === 2 && /You can type here instead/.test(seen(b)), asked());
      for (const path of ["/api/lookup/people", "/api/lookup/profiles"]) answer.answers[path] = FIXTURES.demo[path];
      await go(b, "alerts");
      await go(b, "favorites");
      check(`${how}: but when the page opens again`, asked() === 4 && seen(b).includes("Anna Example") && control(b, "FAVORITES_TO_PROFILE").localName === "select", asked());
    }
  },

  async "names instead of numbers"() {
    const b = await open(server("demo"));
    await go(b, "favorites");
    const chip = (name) => main(b).querySelectorAll("button, label").find((e) => isShown(e) && b.text(e).includes(name));
    const on = (el) => el.getAttribute("aria-pressed") === "true" || el.getAttribute("aria-checked") === "true" || !!el.querySelector("input:checked");
    if (check("people have names", chip("Anna Example") && chip("Ben Example"))) {
      check("who is chosen", on(chip("Anna Example")) && !on(chip("Ben Example")));
      await b.press(chip("Ben Example"));
      check("choose one more", on(chip("Ben Example")) && saveBarOpen(b));
    }
    const select = control(b, "FAVORITES_FROM_PROFILE");
    if (check("film profiles are a list", select && select.localName === "select", select && select.localName)) {
      check("the saved profile is chosen", select.value === NAMES.PROFILES[0], select.value);
      await b.choose(select, "Example SD");
    }
    const [sent] = await save(b);
    check("numbers and names are sent", sent && sent.set.FAVORITES_JELLYFIN_USER_IDS === `${NAMES.ANNA},${NAMES.BEN}` && sent.set.FAVORITES_FROM_PROFILE === "Example SD" && Object.keys(sent.set).length === 2, JSON.stringify(sent));

    // Saved names that the services no longer know must not vanish or change by themselves.
    const cfg = config("demo"), gone = "0dd00000000000000000000000000009";
    fieldOf(cfg, "FAVORITES_JELLYFIN_USER_IDS").value = `${gone},${NAMES.ANNA}`;
    fieldOf(cfg, "FAVORITES_FROM_PROFILE").value = "Renamed in Radarr";
    const c = await open(server("demo", { "/api/config": [200, cfg] }));
    await go(c, "favorites");
    check("an unknown name is no change", !saveBarOpen(c));
    check("an unknown profile stays visible", control(c, "FAVORITES_FROM_PROFILE").value === "Renamed in Radarr", control(c, "FAVORITES_FROM_PROFILE").value);
    const ben = main(c).querySelectorAll("button, label").find((e) => isShown(e) && c.text(e).includes("Ben Example"));
    if (ben) {
      await c.press(ben);
      const [kept] = await save(c);
      check("an unknown person stays in the list", kept && kept.set.FAVORITES_JELLYFIN_USER_IDS.split(",").includes(gone), JSON.stringify(kept));
    }
  },

  async "a name where only an ID works"() {
    const dashed = NAMES.ANNA.replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-").toUpperCase(), cfg = config("demo");
    fieldOf(cfg, "JELLYFIN_USER_IDS").value = "Ben Example,user_uuid_1";
    fieldOf(cfg, "FAVORITES_JELLYFIN_USER_IDS").value = dashed;
    fieldOf(cfg, "AI_PROFILE_JELLYFIN_USER").value = "ben example";
    const b = await open(server("demo", { "/api/config": [200, cfg] }));
    const chips = (key) => b.document.getElementById("row-" + key).querySelectorAll(".chip").filter(isShown);
    const pressed = (key) => chips(key).filter((c) => c.getAttribute("aria-pressed") === "true").map((c) => b.text(c));
    await go(b, "favorites");
    check("an ID with dashes is that person", pressed("FAVORITES_JELLYFIN_USER_IDS").join() === "Anna Example" && chips("FAVORITES_JELLYFIN_USER_IDS").length === 2,
      chips("FAVORITES_JELLYFIN_USER_IDS").map((c) => b.text(c)));
    await go(b, "connections");
    const all = () => chips("JELLYFIN_USER_IDS").map((c) => b.text(c));
    check("nobody looks chosen", !pressed("JELLYFIN_USER_IDS").length, pressed("JELLYFIN_USER_IDS"));
    check("and why", all().includes("Ben Example (not an ID, take it out)") && all().includes("user_uuid_1 (not an ID, take it out)"), all());
    check("looking is no change", !saveBarOpen(b));
    for (const text of ["Ben Example (not", "user_uuid_1", "Ben Example"]) {
      await b.press(chips("JELLYFIN_USER_IDS").find((c) => b.text(c).startsWith(text)));
      check(`the focus stays with the people after "${text}"`, chips("JELLYFIN_USER_IDS").includes(b.document.activeElement), b.document.activeElement.localName);
    }
    check("they can be taken out", all().join() === "Anna Example,Ben Example" && pressed("JELLYFIN_USER_IDS").join() === "Ben Example", all());
    const [sent] = await save(b);
    check("the ID is saved instead", sent && sent.set.JELLYFIN_USER_IDS === NAMES.BEN, JSON.stringify(sent));
    await go(b, "taste");
    const select = control(b, "AI_PROFILE_JELLYFIN_USER");
    check("here a name is as good as an ID", b.text(select.options.find((o) => o.value === select.value), true) === "Ben Example", select.value);
  },

  async "names are asked for once at a time"() {
    const waiting = [], later = () => new Promise((done) => waiting.push(done));
    const b = await open(server("demo", { "/api/lookup/people": later, "/api/lookup/profiles": later }));
    const asked = () => b.requests.filter((r) => r.path.startsWith("/api/lookup/")).length;
    for (const text of ["r", "ra", "rad", "rada", "radar", "radarr", "prof", "jellyfin"]) await b.type(b.$("#search"), text);
    check("every letter waits for the same answer", asked() === 2, asked());
    await go(b, "favorites");
    await b.press(control(b, "FAVORITES_ENABLED"));
    await save(b);   // the address of the service may have changed with it
    check("after a save it asks again", asked() === 4, asked());
    const list = (name) => [200, { items: [{ value: NAMES.ANNA, label: name }] }];
    const [oldPeople, oldProfiles, ...fresh] = waiting;
    fresh.forEach((done) => done(list("New Name")));
    await b.settle();
    oldPeople(list("Old Name"));
    oldProfiles(list("Old Name"));
    await b.settle();
    await go(b, "alerts");
    await go(b, "favorites");
    check("a late answer from before is not kept", seen(b).includes("New Name") && !seen(b).includes("Old Name") && asked() === 4, seen(b));
  },

  async "back to the first address"() {
    const b = await open(server("empty")), place = b.window && b.context.location;
    const move = async (hash) => { place.hash = hash; b.own.dispatchEvent(new Event_("hashchange")); await b.settle(); };
    check("opened without a page", place.hash === "" && b.text(b.$("h1")) === "At a glance", b.text(b.$("h1")));
    await go(b, "trakt");
    check("the address names the page", place.hash === "trakt", place.hash);
    await move("");
    check("back leads to the first page", b.text(b.$("h1")) === "At a glance", b.text(b.$("h1")));
    check("without a new entry in the history", place.hash === "", place.hash);
    await move("#alerts");
    check("forward works too", b.text(b.$("h1")) === "Alerts");
    await move("#nothing-here");
    check("an unknown page changes nothing", b.text(b.$("h1")) === "Alerts");
  },

  async "a save sends exactly what was changed"() {
    const b = await open(server("demo"));
    await go(b, "favorites");
    const group = b.all('[role="radiogroup"]').find((g) => g.querySelectorAll('input[type="radio"]').some((r) => r.value === "dry-run"));
    if (!check("three states are radio buttons", group)) return;
    const radios = group.querySelectorAll('input[type="radio"]');
    check("Off, Dry run, On", radios.map((r) => r.value).join() === "off,dry-run,on" && radios.map((r) => b.text(r.labels[0])).join() === "Off,Dry run,On", radios.map((r) => r.labels.length && b.text(r.labels[0])));
    check("the group has a name", group.hasAttribute("aria-label") || group.hasAttribute("aria-labelledby"));
    check("the saved state is chosen", radios.find((r) => r.checked).value === "dry-run");
    await b.press(radios[2]);
    await go(b, "scheduler");
    await b.type(control(b, "RUN_INTERVAL_MINUTES"), "20");
    const again = b.all("#nav button, #nav a").find((e) => b.text(e, true).includes("Keeping titles"));
    check("the menu shows where something waits", /1/.test(b.text(again, true)), b.text(again, true));
    const leave = new Event_("beforeunload", { cancelable: true });
    b.own.dispatchEvent(leave);
    check("leaving the page warns", leave.defaultPrevented);
    const sent = await save(b);
    check("one save", sent.length === 1);
    check("exactly the changed settings", sent[0] && JSON.stringify(Object.entries(sent[0].set).sort()) === '[["KEEP_MODE","on"],["RUN_INTERVAL_MINUTES","20"]]' && !(sent[0].reset || []).length, JSON.stringify(sent[0]));
    check("nothing left to save", !saveBarOpen(b));
    check("the focus is not lost with the button", b.document.activeElement === b.$("h1"), b.document.activeElement.id);
    await b.tick(60000);
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "typed while it saves"() {
    let done = null;
    const answer = server("empty"), plain = (request) => { delete answer.answers["POST /api/config"]; return answer(request); };
    answer.answers["POST /api/config"] = (request) => new Promise((go) => { done = () => go(plain(request)); });
    const b = await open(answer);
    await go(b, "scheduler");
    await b.type(control(b, "RUN_INTERVAL_MINUTES"), "20");
    await b.press(b.$("#btn-save"));
    await b.type(control(b, "RUN_INTERVAL_MINUTES"), "25");
    done();
    await b.settle();
    check("the newer value is still there", control(b, "RUN_INTERVAL_MINUTES").value === "25" && saveBarOpen(b));
    check("the focus stays where someone types", b.document.activeElement === control(b, "RUN_INTERVAL_MINUTES"), b.document.activeElement.id);
    const [sent] = await save(b);
    check("and is saved next", sent && sent.set.RUN_INTERVAL_MINUTES === "25", JSON.stringify(sent));
  },

  async "values as the program reads them"() {
    const cfg = config("empty"), env = (key, value) => Object.assign(fieldOf(cfg, key), { source: "env", value, env_value: value, is_set: true });
    env("FAVORITES_SAB_PRIORITY", "Normal");
    env("KEEP_STAR_THRESHOLD", "12");
    env("FAVORITES_DRY_RUN", "false");   // what the server makes of an empty line in .env
    const b = await open(server("empty", { "/api/config": [200, cfg] }));
    await go(b, "favorites");
    const priority = () => control(b, "FAVORITES_SAB_PRIORITY"), stars = () => control(b, "KEEP_STAR_THRESHOLD");
    check("capitals make no difference", priority().value === "normal", priority().value);
    await b.choose(priority(), "high");
    await b.choose(priority(), "normal");
    check("the same word is no change", !saveBarOpen(b));
    check("a value nobody offers is not shown as another one", stars().value === "12" && /12 \(not in the list\)/.test(b.text(stars(), true)), b.text(stars(), true));
    const box = () => control(b, "FAVORITES_DRY_RUN");
    check("the switch is off", !box().checked);
    await b.press(box());
    const [sent] = await save(b);
    check("one press switches it on", sent && JSON.stringify(sent.set) === '{"FAVORITES_DRY_RUN":"true"}', JSON.stringify(sent));
  },

  async "what is no change"() {
    const b = await open(server("empty"));
    await go(b, "scheduler");
    const minutes = () => control(b, "RUN_INTERVAL_MINUTES");
    await b.type(minutes(), "15");
    check("typing the default value", !saveBarOpen(b));
    await b.type(minutes(), "20");
    check("another value", saveBarOpen(b));
    await b.type(minutes(), "15");
    check("back to the default value", !saveBarOpen(b));
    await b.choose(control(b, "LOG_LEVEL"), "DEBUG");
    await b.choose(control(b, "LOG_LEVEL"), "INFO");
    check("a choice there and back", !saveBarOpen(b));
    await b.press(control(b, "DRY_RUN"));
    check("a switch", saveBarOpen(b));
    await b.press(control(b, "DRY_RUN"));
    check("a switch there and back", !saveBarOpen(b));
    await b.type(minutes(), "20");
    await b.press(b.$("#btn-discard"));
    check("Discard", !saveBarOpen(b) && minutes().value !== "20");
    check("nothing was sent", posts(b).length === 0);
  },

  async "two ways to start small"() {
    const b = await open(server("empty"));
    await go(b, "cascade");
    const text = FIXTURES.empty["/api/shows/examples"][1].text, says = (key) => seen(b).includes(text[key]);
    check("the example of today", says("0-0-1"));
    await b.press(b.button(/^first 2/i, main(b)));
    check("two episodes: the field and the sentence", control(b, "NEW_SHOW_FIRST_EPISODES").value === "2" && says("2-0-1"));
    await b.press(b.button(/^first 4/i, main(b)));
    check("four and the last one", control(b, "NEW_SHOW_FIRST_EPISODES").value === "4" && says("4-1-1"));
    check("the button is marked", b.button(/^first 4/i, main(b)).getAttribute("aria-pressed") === "true"
      && b.button(/^first 2/i, main(b)).getAttribute("aria-pressed") === "false");
    await b.type(control(b, "NEW_SHOW_FIRST_EPISODES"), "3");
    check("typing moves the sentence", says("3-1-1"));
    await b.type(control(b, "NEW_SHOW_FIRST_EPISODES"), "x");
    check("nonsense gets an answer", seen(b).includes("Enter a whole number"));
    await b.type(control(b, "NEW_SHOW_FIRST_EPISODES"), "4");
    check("nothing was sent", posts(b).length === 0);
    const [sent] = await save(b);
    check("only what is new is sent", sent && JSON.stringify(sent.set) === JSON.stringify({ NEW_SHOW_FIRST_EPISODES: "4", NEW_SHOW_LAST_EPISODE: "true" }), JSON.stringify(sent));
    const again = await open(server("empty"));
    await go(again, "cascade");
    await again.type(control(again, "NEW_SHOW_FIRST_EPISODES"), "3");
    check("typed", seen(again).includes(text["3-0-1"]), seen(again));
    await again.press(again.$("#btn-discard"));
    check("Discard takes the sentence back too", seen(again).includes(text["0-0-1"]) && !seen(again).includes(text["3-0-1"]), seen(again));
  },

  async "taking changes back"() {
    const errors = { RUN_INTERVAL_MINUTES: "Must be at least 1." };
    const b = await open(server("empty", { "POST /api/config": () => [400, { errors }] }));
    await go(b, "scheduler");
    const box = () => control(b, "RUN_INTERVAL_MINUTES"), flash = () => b.text(b.$("#flash")), reason = () => b.text(b.$("#e-RUN_INTERVAL_MINUTES"));
    const clean = () => !saveBarOpen(b) && box().value !== "0" && box().getAttribute("aria-invalid") !== "true" && !reason() && !flash();
    const now = () => `${box().value} / ${box().getAttribute("aria-invalid")} / ${reason()} / ${flash()}`;
    const undo = () => b.button(/^undo$/i, b.$("#row-RUN_INTERVAL_MINUTES"));
    const old = box().value;
    check("nothing to undo at first", !undo());
    await b.type(box(), "20");
    await b.press(undo());
    check("Undo brings the old value back", box().value === old && !saveBarOpen(b) && !undo(), now());
    check("the focus is on the field", b.document.activeElement === box(), b.document.activeElement.id);
    for (const [how, back] of [["Undo", () => b.press(undo())], ["Discard", () => b.press(b.$("#btn-discard"))]]) {
      await b.type(box(), "0");
      await save(b);
      check(`before ${how}: the value is called wrong`, reason() === errors.RUN_INTERVAL_MINUTES && /1 setting needs fixing/.test(flash()), now());
      await back();
      check(`${how} clears what was wrong too`, clean(), now());
    }
    await b.type(box(), "0");
    await save(b);
    await b.type(box(), "30");
    check("the message goes once the value is another one", !flash() && !reason() && saveBarOpen(b), now());
  },

  async "a message stays its own time"() {
    const b = await open(server("empty")), flash = () => b.text(b.$("#flash"));
    await go(b, "scheduler");
    for (const minutes of ["20", "25"]) {
      await b.type(control(b, "RUN_INTERVAL_MINUTES"), minutes);
      await save(b);
      check("saved", /^Saved\./.test(flash()), flash());
      await b.tick(5000);
    }
    check("the time of the first message does not end the second", /^Saved\./.test(flash()), flash());
    await b.tick(5000);
    check("then it goes by itself", !flash(), flash());
  },

  async "keys and own values"() {
    const cfg = config("empty");
    Object.assign(fieldOf(cfg, "WATCH_THRESHOLD"), { source: "gui", value: "0.9", env_value: "0.8", is_set: true });
    Object.assign(fieldOf(cfg, "SONARR_API_KEY"), { source: "env", is_set: true, env_is_set: true });
    const b = await open(server("empty", { "/api/config": [200, cfg] }));
    await go(b, "cascade");
    await b.press(b.button(/revert/i, main(b)));
    let [sent] = await save(b);
    check("back to the value of .env", sent && (sent.reset || []).join() === "WATCH_THRESHOLD" && !Object.keys(sent.set || {}).length, JSON.stringify(sent));
    await go(b, "connections");
    await b.type(control(b, "SONARR_API_KEY"), "typed-key");
    check("a key is hidden while it is typed", control(b, "SONARR_API_KEY").type === "password");
    [sent] = await save(b);
    check("a new key is sent", sent && sent.set.SONARR_API_KEY === "typed-key");
    check("and not shown afterwards", control(b, "SONARR_API_KEY").value === "" && !b.text(b.document.body, true).includes("typed-key"));

    const key = () => control(b, "SONARR_API_KEY"), clear = () => b.button(/^clear$/i, b.document.getElementById("row-SONARR_API_KEY"));
    await b.type(key(), " ");
    check("a space is not a new key", !saveBarOpen(b));
    await b.type(key(), "");
    await b.press(clear());
    check("Clear says what it will do", saveBarOpen(b) && /will be cleared/i.test(key().placeholder), key().placeholder);
    await b.type(key(), "x");
    await b.type(key(), "");
    check("typing takes it back", !saveBarOpen(b) && !/cleared/i.test(key().placeholder) && clear(), key().placeholder);
    await b.press(clear());
    [sent] = await save(b);
    check("Clear is sent", sent && JSON.stringify(sent.set) === '{"SONARR_API_KEY":""}', JSON.stringify(sent));
  },

  async "a wrong value is found and read out"() {
    const errors = { SCRIPT_TIMEOUT_MINUTES: "Must be at least 1." };
    const b = await open(server("empty", { "POST /api/config": () => [400, { errors }] }));
    await go(b, "scheduler");
    const box = () => control(b, "SCRIPT_TIMEOUT_MINUTES");
    if (!check("Advanced is there", box())) return;
    check("Advanced is closed at first", !isShown(box()));
    const opener = box().closest("details") ? box().closest("details").querySelector("summary") : b.button(/advanced/i, main(b));
    await b.press(opener);
    await b.type(box(), "0");
    await go(b, "alerts");
    await go(b, "scheduler");
    check("a changed field is not hidden under Advanced", isShown(box()));
    await go(b, "alerts");  // the wrong field is on another page
    await save(b);
    check("the page with the wrong value opens", b.text(b.$("h1")) === "Schedule and safety", b.text(b.$("h1")));
    if (!check("the wrong field is visible", box() && isShown(box()))) return;
    check("the focus is on it", b.document.activeElement === box(), b.document.activeElement.id);
    check("it is marked as wrong", box().getAttribute("aria-invalid") === "true");
    const described = (box().getAttribute("aria-describedby") || "").split(/\s+/).map((id) => b.document.getElementById(id)).filter(Boolean).map((e) => b.text(e)).join(" ");
    check("the reason belongs to the field", described.includes(errors.SCRIPT_TIMEOUT_MINUTES), described);
    check("the change is still there", saveBarOpen(b) && box().value === "0");
    await b.type(box(), "30");
    check("a new value is no longer called wrong", box().getAttribute("aria-invalid") !== "true");
    noNonsense(b, "a wrong value");

    // The request may have been carried out even if its answer never came.
    for (const [how, failure, says, sure] of [["no answer", DOWN, "The server didn't answer. It is not certain that your changes were saved. Press Save again.", false],
      ["half an answer", [200, null], "It is not certain that your changes were saved.", false],
      ["signed out", [401, { error: "authentication required" }], "You are no longer signed in. Reload the page and sign in again. Nothing was saved.", true],
      ["refused", [403, { error: "cross-site request refused" }], "cross-site request refused. Nothing was saved.", true]]) {
      const lost = await open(server("empty", { "POST /api/config": () => failure }));
      await go(lost, "scheduler");
      await lost.type(control(lost, "RUN_INTERVAL_MINUTES"), "20");
      await save(lost);
      const said = lost.text(lost.$("#flash"));
      check(`${how}: what is known, and not more`, said.includes(says) && /nothing was saved/i.test(said) === sure, said);
      check(`${how}: the change is still there`, saveBarOpen(lost));
      check(`${how}: no script error`, !lost.errors.length, lost.errors[0]);
    }
  },

  async "a field that depends on another one"() {
    const cfg = config("empty"), page = section(cfg, "favorites");
    page.fields.find((f) => f.key === "FAVORITES_TAG_SERIES").show_if = { FAVORITES_ENABLED: ["true"] };
    page.fields.find((f) => f.key === "FAVORITES_SAB_PRIORITY").show_if = [{ FAVORITES_ENABLED: ["true"], KEEP_MODE: ["on"] }, { KEEP_MODE: ["dry-run"] }];
    const b = await open(server("empty", { "/api/config": [200, cfg] }));
    await go(b, "favorites");
    const shown = (key) => { const el = control(b, key); return !!el && isShown(el); };
    const mode = (value) => b.press(b.all('input[type="radio"]').find((r) => r.value === value && r.closest('[role="radiogroup"]')));
    check("hidden while it does not matter", !shown("FAVORITES_TAG_SERIES") && !shown("FAVORITES_SAB_PRIORITY"));
    await mode("dry-run");
    check("one of two rules is enough", shown("FAVORITES_SAB_PRIORITY"));
    await mode("on");
    check("all parts of a rule must fit", !shown("FAVORITES_SAB_PRIORITY"));
    await b.press(control(b, "FAVORITES_ENABLED"));
    check("shown at once", shown("FAVORITES_TAG_SERIES") && shown("FAVORITES_SAB_PRIORITY"));
    await b.press(control(b, "FAVORITES_TAG_SERIES"));
    await b.press(control(b, "FAVORITES_ENABLED"));
    check("a changed field is never hidden", shown("FAVORITES_TAG_SERIES"));
    const [sent] = await save(b);
    check("what is saved was visible", sent && "FAVORITES_TAG_SERIES" in sent.set, JSON.stringify(sent));
  },

  async "a restart"() {
    const cfg = config("live");
    cfg.waiting = ["FAVORITES_DRY_RUN"];
    cfg.features.find((f) => f.id === "hearts").waiting = true;
    const answer = server("live", { "/api/config": [200, cfg], "POST /api/restart": () => [202, { status: "restarting" }] });
    const b = await open(answer);
    await go(b, "favorites");
    check("says that a change waits", /starts after a restart/i.test(seen(b)), seen(b).slice(0, 500));
    const now = b.button(/restart/i, main(b));
    if (!check("with a button beside it", now)) return;
    await b.press(now);
    if (!check("asks first", dialog(b) && !posts(b).length)) return;
    await b.escape();
    check("Escape does not restart", posts(b).length === 0);
    await b.press(b.$("#btn-restart"));
    await b.press(goAhead(b));
    check("restarts once", posts(b, "/api/restart").length === 1);
    let down = true;
    const after = config("live");
    after.uptime_seconds = 3;
    answer.answers["/api/config"] = () => down ? DOWN : [200, after];
    await b.tick(8000);
    check("waits while nobody answers", dialog(b));
    await b.escape();
    await b.escape();
    check("Escape does not hide that", dialog(b));
    down = false;
    after.uptime_seconds = 5000;
    await b.tick(8000);
    check("the old process does not count", dialog(b) && !/Restarted/.test(seen(b)));
    after.uptime_seconds = 3;
    await b.tick(8000);
    check("goes on when the server is back", !dialog(b), dialog(b) && b.text(dialog(b)));
    check("the notice is gone", !/starts after a restart/i.test(seen(b)));
    check("no script error", !b.errors.length, b.errors[0]);

    let forced = 0;
    const busy = await open(server("live", { "POST /api/restart": (r) => r.body && r.body.force ? (forced++, [202, {}]) : [409, { error: "Wait for this first: Example job.", running: ["Example job"] }] }));
    await busy.press(busy.$("#btn-restart"));
    await busy.press(goAhead(busy));
    check("a running job is named", busy.text().includes("Example job"), busy.text().slice(-300));
    check("and not stopped without a word", forced === 0);
  },

  async "a restart while something runs"() {
    const b = await open(server("live", { "POST /api/restart": (r) => (r.body.force ? [500, { error: "It could not stop." }] : [409, { error: "Wait for this first: Example job.", running: ["Example job"] }]) }));
    const sent = () => posts(b, "/api/restart").map((r) => r.body.force === true).join();
    for (const [how, leave] of [["Cancel", () => b.press(back(b))], ["Escape", () => b.escape()]]) {
      const before = posts(b).length;
      await b.press(b.$("#btn-restart"));
      await b.press(goAhead(b));
      check(`${how}: asks once more`, dialog(b) && /Something is still running/.test(b.text(dialog(b))), dialog(b) && b.text(dialog(b)));
      await leave();
      await b.tick(5000);
      check(`${how}: forces nothing`, !dialog(b) && posts(b).length === before + 1 && !sent().includes("true"), sent());
    }
    await b.press(b.$("#btn-restart"));
    await b.press(goAhead(b));
    await b.press(b.button(/^restart anyway$/i, dialog(b)));
    check("only Restart anyway does", sent() === "false,false,false,true", sent());
    check("and a refusal is shown", dialog(b) && b.text(dialog(b)).includes("It could not stop."), dialog(b) && b.text(dialog(b)));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "a new question answers the old one with no"() {
    const b = await open(server("live", { "POST /api/restart": () => [202, {}] })), said = () => b.run('said.join()', "test/said.js");
    const ask = async (name) => {
      b.run(`App.ask({ title: "${name}?", body: "An example.", ok: "Yes" }).then((yes) => { said.push("${name}: " + yes); });`, "test/ask.js");
      await b.settle();
    };
    b.run("window.said = [];", "test/said.js");
    await ask("First");
    await ask("Second");
    check("the first one is a no", said() === "First: false", said());
    check("the second one is on the page", b.text(dialog(b)).includes("Second?"), b.text(dialog(b)));
    await b.press(goAhead(b));
    check("a yes is for the second one only", said() === "First: false,Second: true", said());
    await b.press(b.$("#btn-restart"));
    await ask("Third");
    await b.press(goAhead(b));
    check("a restart nobody agreed to does not happen", !posts(b).length && !dialog(b), JSON.stringify(posts(b)));
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "the general dry run and a restart"() {
    for (const [saved, waits, says] of [["true", true, "You switched on Dry run for everything. Some parts keep working live until a restart."],
      ["false", true, "You switched off Dry run for everything. Some parts keep to it until a restart."],
      ["true", false, "Dry run is on for everything. Nothing is requested, unlocked, moved or removed."]]) {
      const cfg = config("live");
      Object.assign(fieldOf(cfg, "DRY_RUN"), { source: "gui", value: saved });
      cfg.waiting = waits ? ["DRY_RUN"] : [];
      const b = await open(server("live", { "/api/config": [200, cfg] }));
      check(`${saved}, ${waits ? "waits" : "counts"}: says so`, b.text(b.$("#notices")).includes(says), b.text(b.$("#notices")));
    }
  },

  async "what needs attention has a sign in the menu"() {
    const b = await open(server("live")), entry = (id) => b.text(b.$("#nav-" + id), true), choice = (id) => b.text(menu(b).options.find((o) => o.value === id), true);
    await go(b, "favorites");
    check("titles that wait for a word", /!/.test(entry("favorites")) && /needs attention/.test(choice("favorites")), choice("favorites"));
    check("not where all is well", !/!/.test(entry("trakt")) && !/needs attention/.test(choice("trakt")), choice("trakt"));
    const ended = await open(server("live", { "/api/trakt": [200, { ...copy(FIXTURES.live["/api/trakt"][1]), state: "expired" }] }));
    check("a sign-in that has ended, on every page", /!/.test(ended.text(ended.$("#nav-trakt"), true)));
    await go(ended, "trakt");
    check("and it does not look connected", /Sign-in expired/.test(seen(ended)) && !ended.all(".pill").some((p) => ended.text(p) === "Connected") && ended.button(/reconnect trakt/i, main(ended)), seen(ended));
    const odd = await open(server("live", { "/api/trakt": [200, { ...copy(FIXTURES.live["/api/trakt"][1]), state: "disconnected",
      pending: { user_code: "WXYZ9876", verification_url: "javascript:alert(1)", seconds_left: 600 } }] }));
    await go(odd, "trakt");
    check("only a web address becomes a link", !main(odd).querySelectorAll("a[href]").length && seen(odd).includes("WXYZ9876"));
  },

  async "days and hours"() {
    const b = await open(server("empty")), at = (hours) => `new Date(new Date(Date.now()).setHours(12, 0, 0, 0) - ${hours} * 3600000).toISOString()`;
    for (const [hours, says] of [[0, /^today, 12.00/], [24, /^yesterday, 12.00/], [48, /^\d+ [A-Z][a-z]+( \d{4})?, 12.00/]]) {
      const text = b.run(`App.when(${at(hours)})`, "test/when.js");
      check(`${hours} hours before noon`, says.test(text), text);
    }
    for (const [minutes, says] of [[0, "just now"], [1, "1 minute ago"], [59, "59 minutes ago"], [60, "1 hour ago"], [1439, "23 hours ago"]]) {
      const text = b.run(`App.ago(new Date(Date.now() - ${minutes} * 60000).toISOString())`, "test/ago.js");
      check(`${minutes} minutes ago`, text === says, text);
    }
  },

  async "Trakt is not read out every three seconds"() {
    let left = 600;
    const waiting = { ...copy(FIXTURES.demo["/api/trakt"][1]), state: "disconnected", pending: { user_code: "WXYZ9876", verification_url: "https://trakt.tv/activate", seconds_left: left } };
    const answer = server("demo", { "/api/trakt": () => [200, { ...waiting, pending: { ...waiting.pending, seconds_left: (left -= 3) } }] });
    const b = await open(answer);
    await go(b, "trakt");
    check("the code is shown", seen(b).includes("WXYZ9876"));
    check("and where to enter it", seen(b).includes("trakt.tv/activate"));
    const loud = () => b.all('[aria-live], [role="status"], [role="alert"]').filter((e) => e.getAttribute("aria-live") !== "off").map((e) => b.text(e, true));
    const before = loud(), asked = b.requests.length, shown = seen(b);
    await b.tick(10000);
    check("it keeps asking", b.requests.length >= asked + 3, b.requests.length - asked);
    check("the time runs", seen(b) !== shown);
    check("something tells the state", before.some((t) => t));
    check("nothing is read out again", JSON.stringify(loud()) === JSON.stringify(before), `${before} -> ${loud()}`);
    check("what is read out is one line", before.every((t) => t.length <= 120), before.join(" | "));
    answer.answers["/api/trakt"] = copy(FIXTURES.demo["/api/trakt"]);
    await b.tick(4000);
    check("connected", !seen(b).includes("WXYZ9876") && /connected/i.test(seen(b)));
    check("and that is read out", JSON.stringify(loud()) !== JSON.stringify(before));
    const quiet = b.requests.length;
    await b.tick(60000);
    check("then it stops asking", b.requests.length === quiet);
    await b.press(b.button(/reconnect/i, main(b)));
    check("Reconnect asks Trakt for a code", posts(b, "/api/trakt/connect").length === 1);
  },

  async "a panel of its own"() {
    // What every later panel relies on, seen through one that exists only here.
    const probe = ["test/probe.js", `App.panel("probe", { title: "Probe panel", url: "/api/probe", poll: (data) => data && data.again ? 1000 : 0,
      paint: (p) => [App.h("p", {}, p.data.text), App.h("button", { type: "button", id: "probe-button" }, "Press me")] });`];
    const scripts = [...SCRIPTS.slice(0, -1), probe, SCRIPTS[SCRIPTS.length - 1]];
    const cfg = config("empty");
    section(cfg, "alerts").panels = ["probe"];
    const replies = [], answer = server("empty", { "/api/config": [200, cfg], "/api/probe": () => new Promise((done) => replies.push(done)) });
    const b = await open(answer, scripts);
    const asked = () => b.requests.filter((r) => r.path === "/api/probe").length;
    await go(b, "alerts");
    check("shows that it loads", /loading/i.test(seen(b)) && seen(b).includes("Probe panel"));
    await go(b, "tmdb");
    await go(b, "alerts");
    if (!check("asks again when the page opens again", replies.length === 2, replies.length)) return;
    replies[1]([200, { text: "new answer", again: true }]);
    await b.settle();
    check("shows the answer", seen(b).includes("new answer") && !/loading/i.test(seen(b)));
    replies[0]([200, { text: "old answer" }]);
    await b.settle();
    check("a late answer is dropped", seen(b).includes("new answer") && !seen(b).includes("old answer"));
    b.$("#probe-button").focus();
    await b.tick(1100);
    check("asks again by itself", asked() === 3, asked());
    replies[2]([200, { text: "third answer", again: true }]);
    await b.settle();
    check("the focus stays on the button", seen(b).includes("third answer") && b.document.activeElement.id === "probe-button", b.document.activeElement.id);
    await b.tick(1100);
    replies[3]([500, { error: "It broke." }]);
    await b.settle();
    check("after an error the old answer stays", seen(b).includes("third answer") && seen(b).includes("It broke.") && b.button(/try again/i, main(b)), seen(b));
    await b.press(b.button(/try again/i, main(b)));
    replies[4]([200, { text: "fifth answer", again: true }]);
    await b.settle();
    check("and goes when it works again", seen(b).includes("fifth answer") && !seen(b).includes("It broke."));
    await b.tick(1100);
    await go(b, "tmdb");
    replies[5]([200, { text: "too late", again: true }]);
    await b.settle();
    const before = asked();
    await b.tick(20000);
    check("a closed page asks for nothing", asked() === before, asked() - before);
    check("no script error", !b.errors.length, b.errors[0]);
  },

  async "asking without end"() {
    const b = await open(server("empty"));
    b.run('(async () => { for (;;) await App.api("/api/trakt"); })();', "test/loop.js");
    const end = await b.settle().then(() => "", (error) => error.message);
    check("ends, and says why", /^the page never stops asking: \d+ requests, the last one for \/api\/trakt$/.test(end), end);
  },

  async "a fault in a script is shown"() {
    const b = await open(server("empty"));
    b.run('setTimeout(() => {\n throw new Error("on purpose"); }, 5);', "js/panels/keep.js");
    await b.tick(10);
    check("which file and which line", /panels\/keep\.js/.test(b.text()) && /line 2\b/.test(b.text()), b.text().slice(0, 600));
    check("and that nothing else is touched", /not affected/i.test(b.text()));
    const c = await open(server("empty"));
    c.run('Promise.reject(new Error("on purpose"));', "js/panels/keep.js");
    await c.settle();
    check("also for a promise", /not affected/i.test(c.text()));
    await go(c, "alerts");
    check("the page still works", c.text(c.$("h1")) === "Alerts");
  },

  async "without settings"() {
    for (const [how, failure] of [["error", [500, { error: "broken" }]], ["lost", DOWN]]) {
      const b = await open(server("empty", { "/api/config": () => failure }));
      check(`${how}: says so`, /couldn't|didn't|can't/i.test(b.text()), b.text());
      check(`${how}: no script error`, !b.errors.length, b.errors[0]);
      noNonsense(b, `without settings, ${how}`);
    }
  },

  async "searching and testing"() {
    const b = await open(server("demo", { "POST /api/validate": () => [200, { ok: false, output: "\u2713 Sonarr\n\u2717 Radarr: no answer\n" }] }));
    await b.type(b.$("#search"), "threshold");
    check("finds a setting on another page", seen(b).includes(fieldOf(config("demo"), "WATCH_THRESHOLD").label) && !control(b, "SMTP_HOST"));
    await b.type(b.$("#search"), "jellyfin user ids");
    check("finds names too", !b.errors.length, b.errors[0]);
    namesAndIds(b, "search");
    await b.type(b.$("#search"), "zzz");
    check("finds nothing", /no settings match/i.test(seen(b)));
    await b.type(b.$("#search"), "");
    await b.press(b.$("#btn-test"));
    check("the result of the test", dialog(b) && b.text(dialog(b)).includes("Radarr: no answer"));
    await b.escape();
    check("the focus is back", b.document.activeElement.id === "btn-test", b.document.activeElement.id);

    for (const [how, result] of [["a result", [200, { ok: true, output: "\u2713 Sonarr\n" }]], ["no answer", DOWN]]) {
      let done = null;
      const c = await open(server("demo", { "POST /api/validate": () => new Promise((go) => { done = go; }) }));
      await c.press(c.$("#btn-test"));
      check(`${how}: says that it is testing`, dialog(c) && /Checking every service/.test(c.text(dialog(c))));
      await c.escape();
      done(result);
      await c.settle();
      check(`${how} after closing opens nothing`, !dialog(c), dialog(c) && c.text(dialog(c)));
      await c.press(c.$("#btn-test"));
      await c.escape();
      await c.press(c.$("#btn-restart"));
      done(result);
      await c.settle();
      check(`${how} does not take the place of a question`, /Restart the scheduler/.test(c.text(dialog(c))), c.text(dialog(c)));
      check(`${how}: no script error`, !c.errors.length, c.errors[0]);
    }
  },
};

(async () => {
  for (const [name, test] of Object.entries(tests)) {
    const before = bad.length;
    try { await test(); } catch (error) { count += 1; bad.push(`stopped: ${(error && error.stack || String(error)).split("\n").slice(0, 5).join("\n      ")}`); }
    bad.splice(before, bad.length - before, ...[...new Set(bad.slice(before))].map((line) => `${name}: ${line}`));
  }
  if (bad.length) console.log(`${bad.length} of ${count} checks failed\n\n  ` + bad.slice(0, 60).join("\n  "));
  else console.log(`${count} checks, all good`);
  process.exitCode = bad.length ? 1 : 0;
  setTimeout(() => process.exit(), 50).unref();
})();
