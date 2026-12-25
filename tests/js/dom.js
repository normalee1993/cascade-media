"use strict";

// A small stub browser: enough of the DOM for the settings page, and as strict
// as the real one where a fault would go unnoticed. What the page's
// Content-Security-Policy blocks throws here, a read-only property can't be
// set, a removed element loses the focus, an unknown selector is an error.
// It knows nothing about layout: how the page looks needs a person.

const vm = require("vm");

const HTML = "http://www.w3.org/1999/xhtml";
const VOID = new Set(["area", "br", "col", "hr", "img", "input", "link", "meta", "source", "wbr"]);
const FOCUSABLE = new Set(["button", "input", "select", "textarea", "summary"]);
const blocked = (what) => { throw new Error(`the Content-Security-Policy blocks ${what}`); };

class Target {
  constructor() { this._listeners = []; }
  addEventListener(type, fn, options) {
    if (typeof fn !== "function" && !(fn && fn.handleEvent)) throw new TypeError("not a listener: " + fn);
    if (!this._listeners.some((l) => l.type === type && l.fn === fn)) {
      this._listeners.push({ type, fn, once: !!(options && options.once) });
    }
  }
  removeEventListener(type, fn) { this._listeners = this._listeners.filter((l) => l.type !== type || l.fn !== fn); }
  dispatchEvent(event) {
    event.target = event.target || this;
    for (let at = this; at; at = at._up ? at._up() : null) {
      event.currentTarget = at;
      const direct = at["on" + event.type];
      const all = [...at._listeners.filter((l) => l.type === event.type)];
      if (typeof direct === "function") all.unshift({ fn: direct });
      for (const listener of all) {
        if (listener.once) at.removeEventListener(event.type, listener.fn);
        try {
          if (listener.fn.handleEvent) listener.fn.handleEvent(event); else listener.fn.call(at, event);
        } catch (error) { this._browser().thrown(error); }
        if (event._now) break;
      }
      if (!event.bubbles || event._stop) break;
    }
    return !event.defaultPrevented;
  }
}

class Event_ {
  constructor(type, init) {
    Object.assign(this, { bubbles: false, cancelable: false, detail: null }, init, { type, target: null, defaultPrevented: false });
  }
  preventDefault() { this.defaultPrevented = this.cancelable; }
  stopPropagation() { this._stop = true; }
  stopImmediatePropagation() { this._stop = this._now = true; }
}

class Node_ extends Target {
  constructor(doc) { super(); this.ownerDocument = doc; this.parentNode = null; this.childNodes = []; }
  _up() { return this.parentNode || (this === this.ownerDocument ? this.ownerDocument.defaultView : null); }
  _browser() { return this.ownerDocument._browser_; }
  get parentElement() { return this.parentNode instanceof Element_ ? this.parentNode : null; }
  get firstChild() { return this.childNodes[0] || null; }
  get lastChild() { return this.childNodes[this.childNodes.length - 1] || null; }
  _sibling(step) { const all = this.parentNode ? this.parentNode.childNodes : []; return all[all.indexOf(this) + step] || null; }
  get nextSibling() { return this._sibling(1); }
  get previousSibling() { return this._sibling(-1); }
  get isConnected() { return this.ownerDocument.contains(this); }
  hasChildNodes() { return this.childNodes.length > 0; }
  contains(other) { for (let at = other; at; at = at.parentNode) if (at === this) return true; return false; }
  _nodes(items) { return items.flatMap((i) => i instanceof Node_ ? (i.nodeType === 11 ? [...i.childNodes] : [i]) : [new Text_(this.ownerDocument, String(i))]); }
  _insert(items, index) {
    for (const node of this._nodes(items)) {
      if (node.contains(this)) throw new Error("an element can't be put into itself");
      const old = node.parentNode;
      if (old) { if (old === this && old.childNodes.indexOf(node) < index) index -= 1; old.removeChild(node); }
      this.childNodes.splice(index++, 0, node);
      node.parentNode = this;
    }
  }
  appendChild(node) { if (!(node instanceof Node_)) throw new TypeError("appendChild needs a node"); this._insert([node], this.childNodes.length); return node; }
  insertBefore(node, before) { this._insert([node], before ? this.childNodes.indexOf(before) : this.childNodes.length); return node; }
  removeChild(node) {
    const index = this.childNodes.indexOf(node);
    if (index < 0) throw new Error("not a child of this element");
    if (node.contains(this.ownerDocument._active)) this.ownerDocument._active = null;  // the focus is lost, also when it comes back
    this.childNodes.splice(index, 1);
    node.parentNode = null;
    return node;
  }
  replaceChild(node, old) { this.insertBefore(node, old); return this.removeChild(old); }
  append(...items) { this._insert(items, this.childNodes.length); }
  prepend(...items) { this._insert(items, 0); }
  replaceChildren(...items) { const next = this._nodes(items); for (const node of [...this.childNodes]) this.removeChild(node); this._insert(next, 0); }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  before(...items) { this.parentNode._insert(items, this.parentNode.childNodes.indexOf(this)); }
  after(...items) { this.parentNode._insert(items, this.parentNode.childNodes.indexOf(this) + 1); }
  replaceWith(...items) { this.before(...items); this.remove(); }
  get textContent() { return this.childNodes.map((n) => n.textContent).join(""); }
  set textContent(text) { this.replaceChildren(...(text === "" || text == null ? [] : [String(text)])); }
  get children() { return this.childNodes.filter((n) => n instanceof Element_); }
  get firstElementChild() { return this.children[0] || null; }
  get lastElementChild() { return this.children[this.children.length - 1] || null; }
  get childElementCount() { return this.children.length; }
  _all() { return this.children.flatMap((c) => [c, ...c._all()]); }
  querySelectorAll(selector) { const fits = compile(selector); return this._all().filter(fits); }
  querySelector(selector) { return this.querySelectorAll(selector)[0] || null; }
}

class Text_ extends Node_ {
  constructor(doc, text) { super(doc); this.data = text; }
  get nodeType() { return 3; }
  get textContent() { return this.data; }
  set textContent(text) { this.data = String(text); }
  get nodeValue() { return this.data; }
  set nodeValue(text) { this.data = String(text); }
}

class Fragment_ extends Node_ { get nodeType() { return 11; } }

class Element_ extends Node_ {
  constructor(doc, tag, space) {
    super(doc);
    this.localName = space === HTML ? tag.toLowerCase() : tag;
    this.namespaceURI = space;
    this._attributes = new Map();
    this._style = { setProperty(name, value) { this[name] = value; }, removeProperty(name) { delete this[name]; } };
  }
  get nodeType() { return 1; }
  get tagName() { return this.namespaceURI === HTML ? this.localName.toUpperCase() : this.localName; }
  get nodeName() { return this.tagName; }
  setAttribute(name, value) {
    if (name === "style" || /^on/.test(name)) blocked(`setAttribute("${name}")`);
    if (!/^[A-Za-z_][\w:.-]*$/.test(name)) throw new Error(`"${name}" is no attribute name`);
    this._attributes.set(name.toLowerCase(), String(value));
    if (name === "value" && this._value === undefined) this._value = String(value);
    if (["type", "min", "max", "step"].includes(name)) this._onScale();
  }
  /** A slider has no value outside its ends or between two steps: the browser corrects it at once. */
  _onScale() {
    if (this.localName !== "input" || this.type !== "range") return;
    const said = (name, other) => (this.getAttribute(name) === null ? other : Number(this.getAttribute(name)));
    const min = said("min", 0), max = Math.max(min, said("max", 100)), step = said("step", 1);
    const value = this._value === undefined || this._value === "" || Number.isNaN(Number(this._value)) ? (min + max) / 2 : Number(this._value);
    const steps = Math.min(Math.round((Math.min(max, Math.max(min, value)) - min) / step), Math.floor((max - min) / step));
    this._value = String(min + steps * step);
  }
  getAttribute(name) { return this._attributes.has(name.toLowerCase()) ? this._attributes.get(name.toLowerCase()) : null; }
  hasAttribute(name) { return this._attributes.has(name.toLowerCase()); }
  removeAttribute(name) { this._attributes.delete(name.toLowerCase()); }
  toggleAttribute(name, on = !this.hasAttribute(name)) { if (on) this.setAttribute(name, ""); else this.removeAttribute(name); return on; }
  get style() { return this._style; }
  set style(_) { blocked("an inline style"); }
  get innerHTML() { return blocked("innerHTML"); }
  set innerHTML(_) { blocked("innerHTML"); }
  get outerHTML() { return blocked("outerHTML"); }
  set outerHTML(_) { blocked("outerHTML"); }
  insertAdjacentHTML() { blocked("insertAdjacentHTML"); }
  get dataset() {
    const dash = (name) => "data-" + String(name).replace(/[A-Z]/g, (c) => "-" + c.toLowerCase());
    return new Proxy({}, { get: (_, n) => typeof n === "string" && this.hasAttribute(dash(n)) ? this.getAttribute(dash(n)) : undefined,
      set: (_, n, value) => { this.setAttribute(dash(n), value); return true; },
      has: (_, n) => this.hasAttribute(dash(n)), deleteProperty: (_, n) => { this.removeAttribute(dash(n)); return true; } });
  }
  get classList() {
    const names = () => this.className.split(/\s+/).filter(Boolean);
    const put = (list) => { this.className = [...new Set(list)].join(" "); };
    return { add: (...n) => put([...names(), ...n]), remove: (...n) => put(names().filter((x) => !n.includes(x))),
      contains: (n) => names().includes(n),
      toggle: (n, on = !names().includes(n)) => { put(on ? [...names(), n] : names().filter((x) => x !== n)); return on; } };
  }
  matches(selector) { return compile(selector)(this); }
  closest(selector) { const fits = compile(selector); for (let at = this; at instanceof Element_; at = at.parentNode) if (fits(at)) return at; return null; }

  // -- form fields
  get _isBox() { return this.localName === "input" && ["checkbox", "radio"].includes(this.type); }
  get checked() { return this._checked === undefined ? this.hasAttribute("checked") : this._checked; }
  set checked(on) {
    this._checked = !!on;
    if (!on || this.type !== "radio" || !this.name) return;
    let root = this; while (root.parentNode) root = root.parentNode;
    for (const other of root._all()) if (other !== this && other.type === "radio" && other.name === this.name) other._checked = false;
  }
  get options() { return this.localName === "select" ? this._all().filter((o) => o.localName === "option") : undefined; }
  get selected() { return this.localName === "option" ? this._selected === undefined ? this.hasAttribute("selected") : this._selected : undefined; }
  set selected(on) {
    const select = this.closest("select");
    if (on && select) for (const other of select.options) other._selected = false;
    this._selected = !!on;
  }
  get selectedOptions() { const all = this.options, on = all.filter((o) => o.selected); return on.length ? on.slice(-1) : this._nothing ? [] : all.slice(0, 1); }
  get selectedIndex() { return this.options.indexOf(this.selectedOptions[0]); }
  get value() {
    if (this.localName === "select") return this.selectedOptions.length ? this.selectedOptions[0].value : "";
    if (this.localName === "option") return this.hasAttribute("value") ? this.getAttribute("value") : this.textContent.trim();
    if (this._isBox) return this._value === undefined ? "on" : this._value;
    return this._value === undefined ? "" : this._value;
  }
  set value(text) {
    text = text == null ? "" : String(text);
    if (this.localName !== "select") { if (this.localName === "option") this.setAttribute("value", text); this._value = text; this._onScale(); return; }
    const hit = this.options.find((o) => o.value === text);
    for (const option of this.options) option._selected = option === hit;
    this._nothing = !hit;
  }
  get labels() { return this.ownerDocument._all().filter((l) => l.localName === "label" && (l.htmlFor ? l.htmlFor === this.id : l.contains(this))); }
  get list() { return null; }  // like form: only a getter, so assigning it throws
  get form() { return this.closest("form"); }
  select() {}
  setSelectionRange() {}
  get validity() { return { valid: true }; }

  // -- focus and clicks
  get _off() { return this.disabled || !this.isConnected || !isShown(this); }
  focus() {
    const can = FOCUSABLE.has(this.localName) || this.hasAttribute("tabindex") || (this.localName === "a" && this.hasAttribute("href"));
    const modal = this.ownerDocument._dialogs.slice(-1)[0];
    if (!can || this._off || (modal && !modal.contains(this)) || this.ownerDocument.activeElement === this) return;
    this.ownerDocument._active = this;
    this.dispatchEvent(new Event_("focus"));
    this.dispatchEvent(new Event_("focusin", { bubbles: true }));
  }
  blur() { if (this.ownerDocument._active === this) { this.ownerDocument._active = null; this.dispatchEvent(new Event_("blur")); } }
  click() {
    if (this.disabled) return;
    const before = this.checked;
    if (this._isBox) this.checked = this.type === "radio" ? true : !before;
    const event = new Event_("click", { bubbles: true, cancelable: true });
    this.dispatchEvent(event);
    if (event.defaultPrevented) { if (this._isBox) this.checked = before; return; }
    if (this._isBox && this.checked !== before) {
      this.dispatchEvent(new Event_("input", { bubbles: true }));
      this.dispatchEvent(new Event_("change", { bubbles: true }));
    }
    if (this.localName === "summary" && this.parentNode.localName === "details") {
      this.parentNode.open = !this.parentNode.open;
      this.parentNode.dispatchEvent(new Event_("toggle"));
    }
    if (this.localName === "label") {
      const control = this.htmlFor ? this.ownerDocument.getElementById(this.htmlFor) : this.querySelector("input, select, textarea, button");
      if (control) { control.focus(); control.click(); }
    }
    if (this.localName === "button" && this.type === "submit" && this.form) this._submit();
  }
  _submit() {
    const event = new Event_("submit", { bubbles: true, cancelable: true, submitter: this });
    this.form.dispatchEvent(event);
    if (event.defaultPrevented) return;
    if (this.form.getAttribute("method") !== "dialog") blocked("sending a form");
    this.closest("dialog").close(this.value);
  }
  scrollIntoView() {}
  getBoundingClientRect() { const width = this.clientWidth; return { left: 0, top: 0, right: width, bottom: 40, width, height: 40, x: 0, y: 0 }; }
  get clientWidth() { return this.isConnected && isShown(this) ? this._browser().width : 0; }   // everything is as wide as the page
  get offsetWidth() { return 640; }
  get offsetHeight() { return 40; }

  // -- <dialog>
  showModal() {
    if (this.localName !== "dialog") throw new TypeError("showModal is not a function");
    if (this.open || !this.isConnected) throw new Error("this dialog is open already, or not on the page");
    this._before = this.ownerDocument.activeElement;
    this.open = true;
    this.ownerDocument._dialogs.push(this);
    const inside = this._all().filter((e) => FOCUSABLE.has(e.localName) && !e._off);
    this.ownerDocument._active = null;
    (inside.find((e) => e.autofocus) || inside[0] || this).focus();
  }
  close(value) {
    if (!this.open) return;
    this.open = false;
    if (value !== undefined) this.returnValue = value;
    this.ownerDocument._dialogs = this.ownerDocument._dialogs.filter((d) => d !== this);
    if (this._before) this._before.focus();
    queueMicrotask(() => this.dispatchEvent(new Event_("close")));
  }
}

// Properties that only mirror an attribute.
const mirror = (name, attribute, get, set) => Object.defineProperty(Element_.prototype, name,
  { configurable: true, get() { return get(this.getAttribute(attribute)); }, set(value) { set(this, attribute, value); } });
for (const name of ["id", "title", "href", "src", "rel", "target", "name", "placeholder", "autocomplete", "alt", "lang", "min", "max",
  "step", "scope", "label", "role", "method", "wrap", "pattern", "download", "enterKeyHint", "inputMode", "returnValue"]) {
  mirror(name, name, (v) => v || "", (el, a, v) => el.setAttribute(a, v));
}
for (const [name, attribute] of [["className", "class"], ["htmlFor", "for"]]) mirror(name, attribute, (v) => v || "", (el, a, v) => el.setAttribute(a, v));
for (const name of ["hidden", "disabled", "required", "readOnly", "multiple", "open", "autofocus"]) {
  mirror(name, name, (v) => v !== null, (el, a, v) => { if (v) el.setAttribute(a, ""); else el.removeAttribute(a); });
}
for (const name of ["Label", "Pressed", "Current", "Live", "Invalid", "Checked", "Hidden", "Expanded", "Busy"]) {
  mirror("aria" + name, "aria-" + name.toLowerCase(), (v) => v, (el, a, v) => { if (v == null) el.removeAttribute(a); else el.setAttribute(a, v); });
}
mirror("tabIndex", "tabindex", (v) => v === null ? -1 : Number(v), (el, a, v) => el.setAttribute(a, v));
mirror("colSpan", "colspan", (v) => Number(v || 1), (el, a, v) => el.setAttribute(a, v));
mirror("spellcheck", "spellcheck", (v) => v !== "false", (el, a, v) => el.setAttribute(a, v ? "true" : "false"));
Object.defineProperty(Element_.prototype, "type", {
  get() { return this.getAttribute("type") || { button: "submit", input: "text", select: "select-one" }[this.localName] || ""; },
  set(value) { this.setAttribute("type", value); },
});

class Document_ extends Node_ {
  constructor(browser) { super(null); this.ownerDocument = this; this._browser_ = browser; this._active = null; this._dialogs = []; this.title = ""; this.readyState = "complete"; this.hidden = false; this.visibilityState = "visible"; }
  get nodeType() { return 9; }
  get documentElement() { return this.children[0]; }
  get body() { return this.querySelector("body"); }
  get head() { return this.querySelector("head"); }
  get activeElement() { return this._active || this.body; }
  createElement(tag) { return new Element_(this, String(tag), HTML); }
  createElementNS(space, tag) { return new Element_(this, String(tag), space); }
  createTextNode(text) { return new Text_(this, String(text)); }
  createDocumentFragment() { return new Fragment_(this); }
  getElementById(id) { return this._all().find((e) => e.id === String(id)) || null; }
}

/** Can a person see the element? Knows hidden, closed <details> and closed <dialog>. */
function isShown(el) {
  for (let at = el; at instanceof Element_; at = at.parentNode) {
    if (at.hidden || (at.localName === "dialog" && !at.open)) return false;
    const box = at.parentNode;
    if (box instanceof Element_ && box.localName === "details" && !box.open && at.localName !== "summary") return false;
  }
  return true;
}

// Selectors: tag, #id, .class, [attribute], [attribute="value"], :checked,
// :disabled, :focus, :not(...), joined by commas, spaces and ">".
const compiled = new Map();
function compile(selector) {
  if (!compiled.has(selector)) compiled.set(selector, build(selector));
  return compiled.get(selector);
}
function build(selector) {
  const parts = selector.split(/,(?![^[(]*[\])])/).map((one) => one.trim().replace(/\s*>\s*/g, " > ").split(/\s+(?![^[(]*[\])])/));
  const simple = (text) => {
    const tests = [];
    const rest = text.replace(/:not\(([^)]*)\)|\[([\w-]+)(?:([\^$*~]?=)["']?([^"'\]]*)["']?)?\]|([#.:]?)([\w-]+|\*)/g, (all, not, name, how, value, mark, word) => {
      if (not !== undefined) { const inner = build(not); tests.push((e) => !inner(e)); }
      else if (name) tests.push((e) => {
        const has = e.getAttribute(name);
        if (has === null || !how) return has !== null;
        return { "=": has === value, "^=": has.startsWith(value), "$=": has.endsWith(value), "*=": has.includes(value), "~=": has.split(/\s+/).includes(value) }[how];
      });
      else if (mark === "#") tests.push((e) => e.id === word);
      else if (mark === ".") tests.push((e) => e.classList.contains(word));
      else if (mark === ":") {
        const known = { checked: (e) => e.checked || e.selected, disabled: (e) => e.disabled, focus: (e) => e.ownerDocument.activeElement === e };
        if (!known[word]) throw new Error(`the stub browser doesn't know the selector "${selector}"`);
        tests.push(known[word]);
      } else tests.push(word === "*" ? () => true : (e) => e.localName === word.toLowerCase());
      return "";
    });
    if (rest || !tests.length) throw new Error(`the stub browser doesn't know the selector "${selector}"`);
    return (e) => tests.every((t) => t(e));
  };
  const chains = parts.map((steps) => steps.map((s) => (s === ">" ? s : simple(s))));
  const fits = (e, chain, at) => {
    if (!chain[at](e)) return false;
    if (at === 0) return true;
    if (chain[at - 1] === ">") return e.parentNode instanceof Element_ && fits(e.parentNode, chain, at - 2);
    for (let up = e.parentNode; up instanceof Element_; up = up.parentNode) if (fits(up, chain, at - 1)) return true;
    return false;
  };
  return (e) => chains.some((chain) => fits(e, chain, chain.length - 1));
}

/** Read index.html into the document. Scripts are left out: the browser runs them later. */
function parse(doc, html) {
  const open = [doc];
  const plain = (text) => text.replace(/&(amp|lt|gt|quot|#39|nbsp|middot|copy);/g, (_, n) => ({ amp: "&", lt: "<", gt: ">", quot: '"', "#39": "'", nbsp: "\u00a0", middot: "\u00b7", copy: "\u00a9" }[n]));
  const parts = html.replace(/<!--[\s\S]*?-->|<!doctype[^>]*>|<script\b[\s\S]*?<\/script>/gi, "")
    .matchAll(/<\/([\w-]+)\s*>|<([\w-]+)((?:\s+[^\s=>\/]+(?:\s*=\s*(?:"[^"]*"|'[^']*'|[^\s>]+))?)*)\s*(\/?)>|([^<]+)/g);
  for (const [, close, tag, attributes, , text] of parts) {
    const top = open[open.length - 1];
    if (text !== undefined) { if (top !== doc) top.append(plain(text)); continue; }
    if (close) {
      if (top.localName !== close.toLowerCase()) throw new Error(`index.html: </${close}> closes <${top.localName}>`);
      open.pop();
      continue;
    }
    const el = /^(svg|path|circle|rect|g|use|line)$/.test(tag) ? doc.createElementNS("http://www.w3.org/2000/svg", tag) : doc.createElement(tag);
    for (const [, name, , a, b, c] of attributes.matchAll(/([^\s=>\/]+)(\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/g)) el.setAttribute(name, plain(a ?? b ?? c ?? ""));
    if (el.localName === "title") doc._titled = el;
    top.append(el);
    if (!VOID.has(el.localName) && !attributes.endsWith("/")) open.push(el);
  }
  if (open.length !== 1) throw new Error(`index.html: <${open.pop().localName}> is never closed`);
  if (doc._titled) doc.title = doc._titled.textContent;
}

const MOST_REQUESTS = 500;   // of one open page; no test needs a tenth of it
let current = null;
process.on("unhandledRejection", (reason) => { if (current) current.rejected(reason); else throw reason; });

/** One open page. `answer(request)` gives [status, data], an Error for a lost
 *  connection, or a promise of either. Time only passes in tick(). */
class Browser {
  constructor(html, scripts, answer) {
    current = this;
    this.answer = answer;
    this.requests = [];   // {path, method, body}
    this.errors = [];     // whatever went wrong inside a script
    this.now = Date.now();
    this.timers = [];
    this.count = 0;
    this.width = 640;     // a test may change it; settle() tells whoever watches
    this.watched = [];    // {el, fn, width} of every ResizeObserver
    this.document = new Document_(this);
    parse(this.document, html);
    this.window = this._window();
    this.document.defaultView = this.window;
    for (const [name, code] of scripts) this.run(code, name);
  }

  _window() {
    const own = new Target();
    own._browser = () => this;
    const later = (fn, ms, every) => {
      if (typeof fn !== "function") blocked("a timer with text instead of a function");
      this.timers.push({ id: ++this.count, at: this.now + Math.max(0, Number(ms) || 0), fn, every });
      return this.count;
    };
    const stop = (id) => { this.timers = this.timers.filter((t) => t.id !== id); };
    const store = () => { const kept = new Map(); return { getItem: (k) => kept.has(k) ? kept.get(k) : null, setItem: (k, v) => kept.set(k, String(v)), removeItem: (k) => kept.delete(k), clear: () => kept.clear() }; };
    const never = (what) => () => { throw new Error(`${what} is a window the browser can suppress; use <dialog>`); };
    class Watcher { observe() {} unobserve() {} disconnect() {} }
    const { watched } = this;
    class Sizes extends Watcher { constructor(fn) { super(); this.fn = fn; } observe(el) { watched.push({ el, fn: this.fn, width: 0 }); } }
    const box = {
      document: this.document, console: { log() {}, info() {}, debug() {}, warn() {}, error() {} },
      setTimeout: (fn, ms, ...a) => later(a.length ? () => fn(...a) : fn, ms), clearTimeout: stop,
      setInterval: (fn, ms) => later(fn, ms, Math.max(1, Number(ms) || 0)), clearInterval: stop,
      requestAnimationFrame: (fn) => later(() => fn(this.now), 16), cancelAnimationFrame: stop, queueMicrotask,
      fetch: (path, options) => this._fetch(path, options || {}),
      addEventListener: own.addEventListener.bind(own), removeEventListener: own.removeEventListener.bind(own),
      dispatchEvent: (event) => own.dispatchEvent(event),
      confirm: never("confirm()"), alert: never("alert()"), prompt: never("prompt()"),
      scrollTo() {}, scrollX: 0, scrollY: 0, innerWidth: 390, innerHeight: 844, devicePixelRatio: 2,
      matchMedia: (media) => ({ media, matches: false, addEventListener() {}, removeEventListener() {} }),
      getComputedStyle: () => ({ getPropertyValue: () => "" }),
      history: { pushState() {}, replaceState() {}, state: null },
      location: { href: "http://cascade.test/", origin: "http://cascade.test", pathname: "/", search: "", hash: "", reload() {} },
      navigator: { language: "en-US", languages: ["en-US"], userAgent: "stub" },
      localStorage: store(), sessionStorage: store(), ResizeObserver: Sizes, IntersectionObserver: Watcher, MutationObserver: Watcher,
      Event: Event_, CustomEvent: Event_, MouseEvent: Event_, KeyboardEvent: Event_, Node: Node_, Element: Element_, HTMLElement: Element_,
      AbortController, AbortSignal, URL, URLSearchParams, TextEncoder, TextDecoder, structuredClone,
      CSS: { escape: (text) => String(text).replace(/[^\w-]/g, "\\$&") },
      performance: { now: () => this.now },
    };
    this.context = vm.createContext(box);
    const global = vm.runInContext("globalThis", this.context);
    box.window = box.self = global;
    this.own = own;
    vm.runInContext("(now => { const Real = Date; globalThis.Date = class Date extends Real {" +
      "constructor(...a) { if (a.length) super(...a); else super(now()); } static now() { return now(); } }; })", this.context)(() => this.now);
    this._json = vm.runInContext("JSON.parse", this.context);
    return own;
  }

  async _fetch(path, options) {
    const url = new URL(path, "http://cascade.test/");
    if (url.origin !== "http://cascade.test") blocked(`a request to ${url.origin}`);
    const headers = Object.fromEntries(Object.entries(options.headers || {}).map(([k, v]) => [k.toLowerCase(), String(v)]));
    const request = { path: url.pathname, query: url.search, method: options.method || "GET", body: options.body === undefined ? null : JSON.parse(options.body) };
    if (this.requests.length >= MOST_REQUESTS) {   // left without an answer, or the loop would never let go
      this.endless = `the page never stops asking: ${this.requests.length} requests, the last one for ${request.path}`;
      return new Promise(() => {});
    }
    this.requests.push(request);
    let answer = await (request.method !== "GET" && headers["x-cascade-request"] !== "1"
      ? [403, { error: "cross-site request refused" }] : this.answer(request));
    if (options.signal && options.signal.aborted) throw options.signal.reason;
    if (answer instanceof Error) throw answer;
    const [status, data] = answer, text = JSON.stringify(data);
    return { ok: status >= 200 && status < 300, status, headers: { get: () => "application/json" },
      text: async () => text, json: async () => this._json(text) };
  }

  /** Run a script the way a <script src> does. */
  run(code, name) {
    try { return vm.runInContext(code, this.context, { filename: name }); }
    catch (error) { this.thrown(error); return undefined; }
  }
  _place(error) {
    const [, filename, line] = /((?:js|test)\/[\w./-]+\.js):(\d+)/.exec((error && error.stack) || "") || [null, "", "0"];
    return { filename: filename && `http://cascade.test/${filename}`, lineno: Number(line), colno: 1 };
  }
  _failed(error) { this.errors.push((error && error.stack ? error.stack : String(error)).split("\n").slice(0, 4).join(" | ")); }
  thrown(error) {
    this._failed(error);
    this.own.dispatchEvent(new Event_("error", { message: "Uncaught " + error, error, cancelable: true, ...this._place(error) }));
  }
  rejected(reason) {
    this._failed(reason);
    this.own.dispatchEvent(new Event_("unhandledrejection", { reason, cancelable: true }));
  }

  /** Let everything finish that needs no time. */
  async settle() {
    for (let i = 0; i < 12; i++) await new Promise((done) => setImmediate(done));
    if (this.endless) throw new Error(this.endless);
    for (const one of this.watched) {
      const width = one.el.clientWidth;
      if (width === one.width) continue;
      one.width = width;
      try { one.fn([{ target: one.el, contentRect: { width } }]); } catch (error) { this.thrown(error); }
    }
  }
  /** Let `ms` pass. */
  async tick(ms) {
    const end = this.now + ms;
    await this.settle();
    for (let guard = 0; ; guard++) {
      if (guard > 2000) throw new Error("the page never stops setting timers");
      const next = this.timers.filter((t) => t.at <= end).sort((a, b) => a.at - b.at || a.id - b.id)[0];
      if (!next) break;
      this.now = Math.max(this.now, next.at);
      if (next.every) next.at = this.now + next.every; else this.timers = this.timers.filter((t) => t !== next);
      try { next.fn(); } catch (error) { this.thrown(error); }
      await this.settle();
    }
    this.now = end;
  }

  // -- what a person does
  $(selector) { return this.document.querySelector(selector); }
  all(selector) { return this.document.querySelectorAll(selector); }
  async type(el, text) {
    if (el._off) throw new Error(`#${el.id} can't be typed in`);
    el.focus();
    el.value = text;
    el.dispatchEvent(new Event_("input", { bubbles: true }));
    el.dispatchEvent(new Event_("change", { bubbles: true }));
    await this.settle();
  }
  async choose(select, value) {
    if (select._off) throw new Error(`#${select.id} can't be used`);
    select.focus();
    select.value = value;
    if (select.value !== value) throw new Error(`#${select.id} has no choice "${value}"`);
    select.dispatchEvent(new Event_("input", { bubbles: true }));
    select.dispatchEvent(new Event_("change", { bubbles: true }));
    await this.settle();
  }
  async press(el) {
    if (el._off) throw new Error(`"${el.textContent || el.id}" can't be pressed`);
    if (this.document._dialogs.length && !this.document._dialogs.slice(-1)[0].contains(el)) throw new Error("a dialog is in front");
    el.focus();
    el.click();
    await this.settle();
  }
  async escape() {
    const event = new Event_("keydown", { key: "Escape", bubbles: true, cancelable: true });
    const [dialog] = this.document._dialogs.slice(-1);
    this.document.activeElement.dispatchEvent(event);
    if (dialog && dialog.open && !event.defaultPrevented && dialog.dispatchEvent(new Event_("cancel", { cancelable: true }))) dialog.close();
    await this.settle();
  }

  // -- what a person sees
  /** Every piece of text, [{text, el}]. all = also what is hidden. */
  pieces(root = this.document.body, all = false) {
    const out = [];
    const walk = (node) => {
      if (node instanceof Text_) { if (node.data.trim()) out.push({ text: node.data.trim(), el: node.parentNode }); return; }
      if (!all && node instanceof Element_ && !isShown(node)) return;
      node.childNodes.forEach(walk);
    };
    walk(root);
    return out;
  }
  text(root = this.document.body, all = false) {
    const out = [];
    const walk = (node) => {
      if (node instanceof Text_) { out.push(node.data); return; }
      if (!all && node instanceof Element_ && !isShown(node)) return;
      const line = node instanceof Element_ && !/^(a|b|strong|em|i|span|code|small)$/.test(node.localName);
      if (line) out.push(" ");
      node.childNodes.forEach(walk);
      if (line) out.push(" ");
    };
    walk(root);
    return out.join("").replace(/\s+/g, " ").trim();
  }
  button(words, root = this.document.body) {
    return root.querySelectorAll("button, a[href]").find((b) => isShown(b) && words.test(this.text(b) || b.getAttribute("aria-label") || "")) || null;
  }
}
