"use strict";

// "Trakt account": is the sign-in fine, and signing in again with a code.
// GET /api/trakt, POST /api/trakt/connect, POST /api/trakt/cancel.
(() => {
  const { h, button } = App;
  const NOTICE = "Cascade Media uses Trakt but is not endorsed or certified by Trakt";   // Trakt's own wording, exact

  const BAD = {
    disconnected: ["Not connected", "Trakt hasn't been connected yet. The nightly search can't run until it is."],
    expired: ["Sign-in expired", "The Trakt sign-in has expired and couldn't renew itself. The nightly search is paused until you reconnect."],
    rejected: ["Sign-in rejected", "Trakt no longer accepts the saved sign-in. It may have been revoked on trakt.tv. The nightly search is paused until you reconnect."],
  };

  let fault = "";       // why the last button press did nothing
  let countdown = null; // {code, el}: only this changes while a code waits

  const timeLeft = (seconds) => `The code expires in ${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}.`;

  function pill(t) {
    if (!t) return null;
    if (t.pending) return App.pill("wait", "Waiting for approval");
    if (t.state === "unconfigured") return App.pill("off", "Not set up");
    if (t.state === "connected") return t.needs_reconnect ? App.pill("bad", "Reconnect needed") : App.pill("ok", "Connected");
    return App.pill("bad", (BAD[t.state] || ["Unknown"])[0]);
  }

  async function connect(p) {
    if (p.busy) return;
    if (["TRAKT_CLIENT_ID", "TRAKT_CLIENT_SECRET"].some((key) => App.state.pending.has(key))) {
      fault = "Save your changes to the client ID and secret first. Connecting uses the saved values.";
      p.repaint();
      return;
    }
    fault = "";
    finish(p, await p.send("/api/trakt/connect"));
  }

  async function cancel(p) {
    if (p.busy) return;
    fault = "";
    finish(p, await p.send("/api/trakt/cancel"));
  }

  function finish(p, res) {
    if (!res.ok || res.data.ok === false) fault = App.problem(res);
    if (res.data && res.data.trakt) p.use(res.data.trakt); else p.repaint();
  }

  function waiting(p, pending) {
    const url = String(pending.verification_url || "");
    const link = /^https:\/\//.test(url)
      ? h("a", { id: "trakt-link", href: url, target: "_blank", rel: "noopener noreferrer" }, url.replace(/^https:\/\//, "")) : url;
    countdown = { code: pending.user_code, el: h("p", {}, timeLeft(pending.seconds_left)) };
    return [
      h("ol", {},
        h("li", {}, "Open ", link, " on any device and sign in to Trakt."),
        h("li", {}, "Enter this code:", h("br"), h("span", { class: "trakt-code" }, pending.user_code)),
        h("li", {}, "Approve the request. This page updates by itself.")),
      countdown.el,
      h("div", { class: "actions" }, button("trakt-cancel", "Cancel", () => cancel(p))),
    ];
  }

  function paint(p) {
    const t = p.data;
    countdown = null;
    const connectButton = (text, kind) => h("div", { class: "actions" },
      button("trakt-connect", p.busy ? "Connecting…" : text, () => connect(p), kind));
    const parts = [];
    if (t.pending) {
      parts.push(...waiting(p, t.pending));
    } else if (t.state === "unconfigured") {
      parts.push(h("p", {}, "Create an app at developer.trakt.tv/apps (use urn:ietf:wg:oauth:2.0:oob as the redirect URI), then enter its "
        + "client ID below and save. The client secret is needed only if your app has one. A Connect button appears here once the client ID is saved."));
    } else if (t.state === "connected") {
      const left = t.days_left >= 1 ? App.plural(t.days_left, "more day", "more days") : "less than a day";
      parts.push(...(t.needs_reconnect
        ? [h("p", {}, `Trakt no longer renews this sign-in. It still works for ${left}. Press Reconnect before then.`), connectButton("Reconnect Trakt", "primary")]
        : [h("p", {}, `The sign-in renews itself. The current one is good for ${left}.`), connectButton("Reconnect")]));
    } else {
      parts.push(h("p", {}, (BAD[t.state] || ["", "The state of the sign-in is unknown."])[1]),
        connectButton(t.state === "disconnected" ? "Connect Trakt" : "Reconnect Trakt", "primary"));
    }
    if (fault) parts.push(h("p", { class: "msg-err", role: "alert" }, fault));
    else if (t.result && !t.pending) parts.push(h("p", { class: t.result.ok ? "msg-ok" : "msg-err" }, t.result.message));
    return parts;
  }

  App.panel("trakt", {
    title: "Trakt account",
    url: "/api/trakt",
    start: true,   // for the "!" in the menu
    head: (p) => pill(p.data),
    paint,
    // While a code waits only the clock moves, so the code can be selected and copied.
    update(p) {
      const pending = p.data.pending;
      if (!pending || fault || p.busy || !countdown || countdown.code !== pending.user_code) return false;
      countdown.el.textContent = timeLeft(pending.seconds_left);
      return true;
    },
    poll: (t) => (t.pending ? 3000 : 0),
    attention: (t) => App.savedValue("TRAKT_DISCOVERY_ENABLED").toLowerCase() === "true" && !t.pending
      && (t.state !== "connected" || Boolean(t.needs_reconnect)),
    say(p) {
      const t = p.data;
      if (!t) return "";
      if (t.pending) return `Waiting for your approval on Trakt. The code is ${t.pending.user_code}.`;
      if (t.state === "unconfigured") return "Trakt is not set up.";
      if (t.state === "connected") return t.needs_reconnect ? "Trakt needs to be reconnected." : "Trakt is connected.";
      return `Trakt: ${(BAD[t.state] || ["state unknown"])[0]}.`;
    },
    foot: () => h("p", { class: "legal" }, NOTICE),
  });
})();
