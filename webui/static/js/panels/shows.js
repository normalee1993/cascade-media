"use strict";

// "What this means" on New shows and seasons. GET /api/shows/examples:
//   {"episodes": 8, "text": {"<first>-<last 0|1>-<previews 0|1>": sentence}}
// It follows the fields below it, saved or not. The two ideas only fill the fields in.
(() => {
  const { h } = App;
  const FIRST = "NEW_SHOW_FIRST_EPISODES", LAST = "NEW_SHOW_LAST_EPISODE", PREVIEWS = "NEW_SHOW_PREVIEWS";
  const IDEAS = [
    ["shows-idea-2", "First 2 episodes", { [FIRST]: "2", [LAST]: "false", [PREVIEWS]: "true" }],
    ["shows-idea-4", "First 4 and the last one", { [FIRST]: "4", [LAST]: "true", [PREVIEWS]: "true" }],
  ];

  const isOn = (key) => (App.effective(key).toLowerCase() === "true" ? 1 : 0);

  function example(data) {
    const typed = App.effective(FIRST).trim();
    if (!/^\d+$/.test(typed)) return "Enter a whole number of first episodes to see an example.";
    return data.text[`${Math.min(Number(typed), data.episodes)}-${isOn(LAST)}-${isOn(PREVIEWS)}`];
  }

  const chosen = (values) => Object.entries(values).every(([key, value]) => App.effective(key).toLowerCase() === value);

  App.panel("shows", {
    title: "What this means",
    url: "/api/shows/examples",
    follows: true,
    paint: (p) => [
      h("p", {}, example(p.data)),
      h("p", { class: "muted" }, "Two ways to start small. They fill in the fields below; nothing changes until you save."),
      h("div", { class: "actions" }, IDEAS.map(([id, text, values]) => {
        const button = App.button(id, text, () => App.fill(values), "small");
        button.setAttribute("aria-pressed", String(chosen(values)));
        return button;
      })),
    ],
  });
})();
