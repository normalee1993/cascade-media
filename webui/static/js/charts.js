"use strict";

// Line charts as SVG, for any panel.
//
//  const chart = App.lineChart(id)   chart.el goes on the page once and stays there
//  chart.show({
//      label    the picture in one sentence, for screen readers
//      x        {name: "Month", short: [...], long: [...]}   one text per point
//      unit     "TB"
//      lines    [{name, look: "main" | "now", values: [...]}]   as many values as x has texts
//      limit    {name, value} | null                            a level line
//      say      (i) => the line of text about point i
//      caption  of the table with the numbers })
//  chart.fit()   draw it again if its width has changed
//
// It is drawn at its real width, not scaled, so its text is as large on a phone.
// The CSP forbids inline styles: sizes are SVG attributes, colours are classes.
(() => {
  const { h, s } = App;
  const LETTER = 7, ROW = 14;                          // px of 12px text, rather too much than too little
  const DASH = { main: null, now: "7 5" };             // the pattern says which line it is, not only the colour
  const NARROWEST = 240, WIDEST = 760;                 // a phone of 320 px leaves 258
  const number = (value) => Math.max(0, value).toFixed(1);
  const px = (value) => Math.round(value * 10) / 10;

  /** Steps of 1, 2 or 5 (times ten), at most five of them. */
  function steps(top) {
    const rough = (top || 1) / 5, ten = 10 ** Math.floor(Math.log10(rough));
    const step = [1, 2, 5, 10].map((n) => n * ten).find((n) => n >= rough * 0.999);
    const digits = Math.max(0, -Math.floor(Math.log10(step) + 1e-9));
    return Array.from({ length: Math.ceil((top || 1) / step - 1e-9) + 1 }, (_, i) => [i * step, i ? (i * step).toFixed(digits) : "0"]);
  }

  /** A name in rows of at most `most` letters. */
  function wrap(name, most) {
    const rows = [];
    for (const word of name.split(" ")) {
      const last = rows.length - 1;
      if (last >= 0 && `${rows[last]} ${word}`.length <= most) rows[last] += " " + word; else rows.push(word);
    }
    return rows;
  }

  /** Middles for blocks of text: as near as possible to where they belong, none over another. */
  function spread(blocks, top, bottom) {
    const all = [...blocks].sort((a, b) => a.at - b.at), gap = 5;
    let free = top;
    for (const one of all) { one.y = Math.max(one.at, free + one.high / 2); free = one.y + one.high / 2 + gap; }
    free = bottom;
    for (const one of all.reverse()) { one.y = Math.min(one.y, free - one.high / 2); free = one.y - one.high / 2 - gap; }
  }

  App.lineChart = (id) => {
    const picture = s("svg", { class: "chart-picture", role: "img" });
    // A picture takes no keys, so the marker is a slider that lies over it.
    const marker = h("div", { id, class: "chart-marker", role: "slider", tabIndex: 0, "aria-valuemin": 0 });
    const frame = h("div", { class: "chart-frame" }, picture, marker);
    const line = h("p", { class: "chart-says" });
    const numbers = h("div");
    const el = h("div", { class: "chart" }, frame, line,
      h("details", { class: "chart-numbers" }, h("summary", { id: id + "-numbers" }, "Show the numbers"), numbers));
    let data = null, at = null, width = 0, place = null, mark = null;

    function draw() {
      const names = data.lines.concat(data.limit ? [{ ...data.limit, look: "limit" }] : []);
      const last = data.x.long.length - 1, high = width < 480 ? 220 : 270;
      const top = 10, bottom = high - 26;
      const scale = steps(Math.max(...data.lines.flatMap((one) => one.values), data.limit ? data.limit.value : 0));
      const most = scale[scale.length - 1][0];
      const rows = names.map((one) => wrap(one.name, width < 480 ? 8 : 20));
      const left = 10 + LETTER * Math.max(...scale.map(([, text]) => text.length), scale[scale.length - 1][1].length + data.unit.length + 1);
      const right = width - 16 - LETTER * Math.max(...rows.flat().map((row) => row.length));
      const x = (i) => px(left + (right - left) * i / last);
      const y = (value) => px(bottom - (bottom - top) * Math.max(0, value) / most);
      place = { left, right, last, x, y, top, bottom };

      const every = [1, 2, 3, 6, 12, 18, 24].find((n) => (right - left) * n / last >= LETTER * data.x.short[0].length + 8) || last;
      const months = data.x.short.map((text, i) => [text, i]).filter(([, i]) => i % every === 0);
      const blocks = names.map((one, i) => ({ look: one.look, rows: rows[i], high: rows[i].length * ROW,
        end: y(one.look === "limit" ? one.value : one.values[last]) }));
      for (const one of blocks) one.at = one.end;
      spread(blocks, 0, bottom + 4);

      for (const [name, value] of Object.entries({ width, height: high, viewBox: `0 0 ${width} ${high}`, "aria-label": data.label })) picture.setAttribute(name, value);
      mark = s("g", { class: "chart-mark" });
      picture.replaceChildren(
        ...scale.map(([value, text], i) => s("g", {},
          s("line", { class: "chart-grid", x1: left, x2: right, y1: y(value), y2: y(value) }),
          s("text", { class: "chart-text", x: left - 6, y: y(value) + 4, "text-anchor": "end" }, i === scale.length - 1 ? `${text} ${data.unit}` : text))),
        ...months.map(([text, i]) => s("g", {},
          s("line", { class: "chart-grid", x1: x(i), x2: x(i), y1: bottom, y2: bottom + 4 }),
          s("text", { class: "chart-text", x: x(i), y: bottom + 19, "text-anchor": "middle" }, text))),
        ...(data.limit ? [s("line", { class: "chart-limit", x1: left, x2: right, y1: y(data.limit.value), y2: y(data.limit.value), "stroke-dasharray": "3 4" })] : []),
        ...data.lines.map((one) => s("path", { class: `chart-line ${one.look}`, "stroke-dasharray": DASH[one.look],
          d: one.values.map((value, i) => `${i ? "L" : "M"}${x(i)} ${y(value)}`).join("") })),
        ...blocks.map((one) => s("g", { class: `chart-name ${one.look}` },
          s("line", { x1: right + 2, y1: one.end, x2: right + 11, y2: px(one.y) }),   // from the line to its name
          one.rows.map((row, i) => s("text", { class: "chart-text", x: right + 14, y: px(one.y - one.high / 2 + ROW * i + 11) }, row)))),
        mark);
      drawMark();
    }

    function drawMark() {
      if (!place || !mark) return;
      mark.replaceChildren(...(at === null ? [] : [
        s("line", { x1: place.x(at), x2: place.x(at), y1: place.top, y2: place.bottom }),
        ...data.lines.map((one) => s("circle", { class: one.look, cx: place.x(at), cy: place.y(one.values[at]), r: 4 }))]));
    }

    function tell() {
      line.textContent = at === null ? `Point at the picture or use the arrow keys to read one ${data.x.name.toLowerCase()}.` : data.say(at);
      marker.setAttribute("aria-valuenow", at || 0);
      marker.setAttribute("aria-valuetext", data.say(at || 0));
      drawMark();
    }

    function go(i) {
      at = Math.min(data.x.long.length - 1, Math.max(0, i));
      tell();
    }

    function point(e) {
      if (!place) return;
      const box = marker.getBoundingClientRect(), inside = (e.clientX - box.left) * width / (box.width || width);
      go(Math.round((inside - place.left) / (place.right - place.left) * place.last));
    }

    function key(e) {
      const now = at || 0, end = data.x.long.length - 1;
      const next = { ArrowRight: now + 1, ArrowUp: now + 1, ArrowLeft: now - 1, ArrowDown: now - 1,
        PageUp: now + 12, PageDown: now - 12, Home: 0, End: end }[e.key];
      if (next === undefined || e.ctrlKey || e.altKey || e.metaKey) return;
      e.preventDefault();
      go(next);
    }

    marker.addEventListener("pointermove", (e) => { if (data) point(e); });
    marker.addEventListener("pointerdown", (e) => { if (data) point(e); });
    marker.addEventListener("keydown", (e) => { if (data) key(e); });
    marker.addEventListener("focus", () => { if (data && at === null) go(0); });

    function fit() {
      const room = Math.floor(el.clientWidth);
      if (!data || !room) return;   // on a page that is closed
      const now = Math.min(WIDEST, Math.max(NARROWEST, room));
      if (now === width) return;
      width = now;
      draw();
    }

    function show(next) {
      data = next;
      if (at !== null) at = Math.min(at, data.x.long.length - 1);
      marker.setAttribute("aria-label", data.x.name);
      marker.setAttribute("aria-valuemax", data.x.long.length - 1);
      const title = (text) => text[0].toUpperCase() + text.slice(1);
      numbers.replaceChildren(App.table([data.x.name, ...data.lines.map((one) => title(one.name))],
        data.x.long.map((text, i) => [text, ...data.lines.map((one) => `${number(one.values[i])} ${data.unit}`)]), data.caption));
      width = 0;
      fit();
      tell();
    }

    if (typeof ResizeObserver === "function") new ResizeObserver(fit).observe(el);
    else window.addEventListener("resize", fit);
    return { el, show, fit };
  };
})();
