// The page only shows what the app says, and passes on what is clicked. All texts are set as
// text, never as HTML.

const $ = (id) => document.getElementById(id);
const svg = "http://www.w3.org/2000/svg";

function icon(name) {
  const s = document.createElementNS(svg, "svg");
  s.setAttribute("aria-hidden", "true");
  const u = document.createElementNS(svg, "use");
  u.setAttribute("href", "#i-" + name);
  s.append(u);
  return s;
}

function make(tag, className, ...inside) {
  const e = document.createElement(tag);
  if (className) e.className = className;
  e.append(...inside);
  return e;
}

function setText(e, text) {
  if (e.textContent !== text) e.textContent = text;
}

// call returns the error of the app, or null. Values are only ever in the body.
async function call(what, values = {}) {
  try {
    const r = await fetch("/api/" + what, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(values) });
    if (r.ok) return null;
    return (await r.json()).error;
  } catch {
    return { code: "failed", text: "The app does not answer.", next: "Quit it, and start it again. Your spaces stay mounted." };
  }
}

function say(text) { $("said").textContent = text; }

function bytes(n) {
  if (n < 1000) return n + " B";
  for (const unit of ["kB", "MB", "GB", "TB"]) {
    n /= 1000;
    if (n < 999.5 || unit === "TB") return (n < 9.95 ? n.toFixed(1) : Math.round(n)) + " " + unit;
  }
}

// The views. The settings stay open until the user leaves them or has saved.

let state = null;
let inSettings = false;
let spaceView = null; // name of the space whose settings page is open
let asked = null; // how often the menu wanted a new space
let leftWrong = null; // of a form that was closed before the answer came

let navDir = "";

function show(view) {
  for (const id of ["start", "problem", "home", "settings", "space"]) {
    const el = $(id);
    if (id === view && navDir) el.dataset.dir = navDir;
    el.hidden = id !== view;
  }
}

// navigate switches the view in the direction of travel: the new view slides in from
// that side (see the starting styles in the page styles). View transitions were tried
// and dropped: their snapshot sits over the page and swallows clicks while it runs.
function navigate(direction, update) {
  navDir = direction;
  update();
  navDir = "";
}

function render() {
  const s = state;
  document.documentElement.dataset.theme = s.theme;
  if (!s.ready) return show("start");
  if (s.problem && !s.spaces.length) {
    setText($("problem-text"), s.problem.text);
    setText($("problem-next"), s.problem.next || "");
    return show("problem");
  }
  if (s.setup && !inSettings) openSettings();
  if (asked !== null && s.newAsked > asked && !s.setup) { // from the menu of the icon
    leaveSettings();
    if (!dialog.open) openCreate();
  }
  asked = Math.max(asked ?? 0, s.newAsked); // an older answer can come later
  if (inSettings) {
    $("back").hidden = s.setup;
    setText($("version"), "Open-SpaceFS " + s.version);
    setText($("command"), s.command || "");
    $("command").hidden = !s.command;
    return show("settings");
  }
  if (spaceView !== null) {
    const sp = s.spaces.find((x) => x.name === spaceView);
    if (sp) {
      renderSpacePage(sp);
      return show("space");
    }
    spaceView = null; // the space is not there any more
  }
  show("home");
  setText($("bucket"), s.bucket ? "In the bucket " + s.bucket : "");
  $("hint").hidden = !s.hint;
  const wrong = leftWrong || s.listError || s.problem || s.warning;
  $("list-error").hidden = !wrong;
  if (!wrong) setText($("list-error-text"), "");
  if (wrong) {
    if ($("list-error-text").textContent !== wrong.text) say(wrong.text);
    setText($("list-error-text"), wrong.text);
    setText($("list-error-next"), wrong.next || "");
  }
  $("refresh").disabled = s.listing;
  renderSpaces(s.spaces);
  renderUsage(s);
  const known = Boolean(s.listed);
  $("empty").hidden = s.spaces.length > 0 || !known;
  $("new").hidden = !$("empty").hidden; // it has the same button
  $("spaces").hidden = s.spaces.length === 0;
  let sum = "";
  if (s.listing && !known) sum = "Asking the bucket for your spaces";
  else if (known && s.spaces.length) {
    const at = new Date(s.listed).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    sum = `${s.spaces.length === 1 ? "1 space takes" : s.spaces.length + " spaces take"} ${bytes(s.bytes)} in the bucket, with what is left over from deleted files. As of ${at}.`;
  }
  if (s.creating) sum = "Creating " + s.creating;
  setText($("sum"), sum);
}

// The usage rings. A ring shows a share of what its middle counts. The freed ring is only
// there while a mounted space of the new format says how its cleanup stands.
const ringCirc = 2 * Math.PI * 26;
const gauges = {};
for (const id of ["g-bucket", "g-mounted", "g-synced", "g-freed"]) {
  const root = $(id);
  gauges[id] = { root, val: root.querySelector(".val"), text: root.querySelector("text"), sub: root.querySelector(".sub"), svg: root.querySelector("svg"), key: "" };
  gauges[id].svg.setAttribute("aria-label", root.querySelector(".label").textContent);
}

function setGauge(id, fraction, center, sub, label, warn) {
  const g = gauges[id];
  const f = Number.isFinite(fraction) ? Math.min(1, Math.max(0, fraction)) : 0;
  const key = [f.toFixed(3), center, sub, label, warn].join("|");
  if (g.key === key) return;
  g.key = key;
  g.val.setAttribute("stroke-dasharray", `${(f * ringCirc).toFixed(1)} ${ringCirc.toFixed(1)}`);
  setText(g.text, center);
  g.text.classList.toggle("small", center.length > 4);
  setText(g.sub, sub);
  g.svg.setAttribute("aria-valuenow", String(Math.round(f * 100)));
  g.svg.setAttribute("aria-valuetext", label);
  g.root.classList.toggle("warn", Boolean(warn));
}

function renderUsage(s) {
  const spaces = s.spaces || [];
  $("usage").hidden = !s.listed || spaces.length === 0;
  if ($("usage").hidden) return;
  const total = s.bytes ?? spaces.reduce((a, sp) => a + (sp.bytes || 0), 0);
  const mounted = spaces.filter((sp) => sp.folder || sp.canUnmount || sp.canSync);
  const synced = mounted.filter((sp) => sp.state === "uploaded").length;
  const mountedBytes = mounted.reduce((a, sp) => a + (sp.bytes || 0), 0);
  const share = total > 0 ? mountedBytes / total : 0;
  setGauge("g-bucket", share, bytes(total), mounted.length === spaces.length ? "all mounted here" : `${Math.round(100 * share)}% mounted here`,
    `In bucket: ${bytes(total)} in ${spaces.length} spaces, ${Math.round(100 * share)} percent in mounted spaces`, false);
  setGauge("g-mounted", spaces.length ? mounted.length / spaces.length : 0, `${mounted.length}/${spaces.length}`, "spaces",
    `Mounted: ${mounted.length} of ${spaces.length} spaces`, false);
  const notSynced = mounted.length - synced;
  setGauge("g-synced", mounted.length ? synced / mounted.length : 0, `${synced}/${mounted.length}`, notSynced ? "not uploaded" : "all uploaded",
    `Synced: ${synced} of ${mounted.length} mounted spaces are fully uploaded`, notSynced > 0);
  const withCleanup = spaces.filter((sp) => sp.cleanupWaiting !== undefined && sp.cleanupWaiting !== null);
  gauges["g-freed"].root.hidden = withCleanup.length === 0;
  if (withCleanup.length) {
    const waiting = withCleanup.reduce((a, sp) => a + sp.cleanupWaiting, 0);
    const off = withCleanup.some((sp) => sp.cleanupOn === false);
    setGauge("g-freed", total > 0 ? waiting / total : 0, bytes(waiting), off ? "cleanup is off" : "cleanup is on",
      `Can be freed: ${bytes(waiting)} waits for the cleanup, which is ${off ? "off" : "on"}`, off && waiting > 0);
  }
}

// The list. Each space keeps its elements, so that the focus stays where it is.

const rows = new Map();

function renderSpaces(spaces) {
  const names = new Set(spaces.map((s) => s.name));
  for (const [name, row] of rows) {
    if (!names.has(name)) { row.li.remove(); rows.delete(name); }
  }
  spaces.forEach((s, i) => {
    let row = rows.get(s.name);
    if (!row) { row = newRow(s.name); rows.set(s.name, row); }
    const list = $("spaces");
    if (list.children[i] !== row.li) list.insertBefore(row.li, list.children[i] || null);
    fillRow(row, s);
  });
}

function newRow(name) {
  const row = { name, state: make("span", "state"), text: make("p", "quiet"), size: make("span", "size"), does: make("div", "does"), more: make("div", "more"), buttons: {}, was: null, shown: "" };
  row.title = make("h2", "", name);
  row.title.tabIndex = -1; // for the focus while there is no button
  row.li = make("li", "space", row.state, make("div", "", row.title, row.text), row.size, row.does, row.more);
  for (const [what, label] of [["open", "Open folder"], ["sync", "Sync now"], ["unmount", "Unmount"], ["mount", "Mount"]]) {
    const b = make("button", "", label, make("span", "unseen", " " + name));
    b.type = "button";
    b.dataset.what = what;
    b.addEventListener("click", async () => {
      const wrong = await call(what, { name });
      if (wrong) { row.wrong = wrong; say(name + ": " + wrong.text); } else row.wrong = null;
      look();
    });
    row.buttons[what] = b;
    row.does.append(b);
  }
  // The gear opens the settings of this space; the list itself stays clean.
  row.gear = make("button", "icon", icon("settings"), make("span", "unseen", " Settings for " + name));
  row.gear.type = "button";
  row.gear.title = "Settings for " + name;
  row.gear.addEventListener("click", () => navigate("forward", () => { spaceView = name; render(); $("space-title").focus(); }));
  row.does.append(row.gear);
  return row;
}

function fillRow(row, s) {
  const text = s.busy || s.text;
  const picture = s.busy ? "busy" : s.state;
  if (row.picture !== picture) { row.picture = picture; row.state.replaceChildren(icon(picture)); }
  row.li.dataset.state = s.state;
  row.li.toggleAttribute("data-busy", Boolean(s.busy));
  setText(row.text, text);
  setText(row.size, !s.bytes ? "" : bytes(s.bytes));
  const can = { open: s.canOpen, sync: s.canSync && s.state !== "uploaded", unmount: s.canUnmount, mount: s.canMount };
  // The focus stays in the row when its button goes: first on the name, then on a new button.
  const all = Object.values(row.buttons);
  const focused = document.activeElement === row.title || all.includes(document.activeElement) && !can[document.activeElement.dataset.what];
  for (const b of all) b.hidden = !can[b.dataset.what];
  if (focused) (!s.busy && all.find((b) => !b.hidden) || row.title).focus();

  const wrong = s.error || row.wrong;
  const key = JSON.stringify([s.notes, wrong, s.about]);
  if (row.shown !== key) {
    row.shown = key;
    row.more.replaceChildren();
    const read = () => {
      const b = make("button", "", "Got it");
      b.type = "button";
      b.addEventListener("click", async () => { row.wrong = null; await call("dismiss", { name: row.name }); await look(); (all.find((b) => !b.hidden) || row.title).focus(); });
      return b;
    };
    if (wrong) row.more.append(make("div", "wrong", make("p", "", wrong.text, make("span", "quiet", wrong.next || "")), read()));
    for (const n of s.notes || []) {
      const p = make("p", "", n.text, " ", make("span", "quiet", n.next || ""));
      if (n.id) { // a message of the cleanup, that can be marked seen
        const b = make("button", "", "Seen");
        b.type = "button";
        b.addEventListener("click", async () => {
          const wrong = await call("cleanup-seen", { name: s.name, id: n.id });
          if (wrong) { row.wrong = wrong; say(s.name + ": " + wrong.text); } else row.wrong = null;
          look();
        });
        p.append(" ", b);
      }
      row.more.append(p);
    }
    if (s.about) row.more.append(make("div", "about", make("p", "quiet", s.about), read()));
  }
  // What has ended is said aloud. What goes on by itself is not.
  if (row.was && !s.busy) say(`${s.name}: ${s.error ? s.error.text : s.text}`);
  row.was = s.busy;
}

// The settings page of one space, from its gear button in the list.
function renderSpacePage(sp) {
  setText($("space-title"), sp.name);
  setText($("space-state"), sp.busy || sp.text);
  setText($("space-folder"), sp.folder ? "Folder: " + sp.folder : "");
  $("space-folder").hidden = !sp.folder;
  setText($("space-size"), sp.bytes ? `In the bucket: ${bytes(sp.bytes)}` : "");
  renderSpaceCleanup(sp);
}

function closeSpace() {
  const row = spaceView && rows.get(spaceView);
  navigate("backward", () => { spaceView = null; render(); (row?.gear || $("space-title")).focus(); });
}

// The cleanup of the space: a line with what stands, and the buttons for it. Only for a
// mounted space of the new format, whose daemon says how its cleanup stands.
function renderSpaceCleanup(s) {
  const box = $("space-cleanup");
  const key = JSON.stringify([s.name, s.cleanupOn, s.cleanupWaiting, s.alarm, s.leaseElsewhere, s.busy]);
  if (box.dataset.key === key) return;
  const hadFocus = box.contains(document.activeElement);
  box.dataset.key = key;
  box.replaceChildren();
  if (s.cleanupOn === undefined || s.cleanupOn === null) {
    box.append(make("p", "quiet", "Cleanup is for spaces of the new format, while they are mounted here."));
    return;
  }
  const btn = (label, what, extra = {}) => {
    const b = make("button", "", label);
    b.type = "button";
    b.disabled = Boolean(s.busy);
    b.addEventListener("click", async () => {
      const wrong = await call(what, { name: s.name, ...extra });
      const row = rows.get(s.name);
      if (wrong) { if (row) row.wrong = wrong; say(s.name + ": " + wrong.text); } else if (row) row.wrong = null;
      look();
    });
    return b;
  };
  let text = s.cleanupOn ? "Cleanup is on" : "Cleanup is off";
  if (s.cleanupOn && s.leaseElsewhere) text += ", but another computer does it";
  text += ".";
  if (s.cleanupWaiting) text += ` ${bytes(s.cleanupWaiting)} can be freed.`;
  if (s.alarm) text += " It is stopped, as something was wrong.";
  const line = make("div", "cleanbtns");
  if (s.cleanupOn) line.append(btn("Free now", "cleanup-now"));
  line.append(btn(s.cleanupOn ? "Turn cleanup off" : "Turn cleanup on", s.cleanupOn ? "cleanup-off" : "cleanup-on"));
  if (s.leaseElsewhere) line.append(btn("Take over cleanup", "cleanup-take"));
  if (s.alarm) line.append(btn("Clear alarm", "cleanup-clear-alarm", { id: s.alarm }));
  box.append(make("p", "", text), line);
  if (hadFocus) $("space-title").focus();
}

// The settings.

const form = $("setup");
const fieldOf = { "bad-endpoint": "endpoint", "bad-region": "region", "bad-bucket": "bucket-name", "check-bucket": "bucket-name", "bad-access-key": "key", "check-key-id": "key", "bad-secret": "secret", "check-secret": "secret" };

function chooseService() {
  const service = form.elements.service.value;
  for (const f of form.querySelectorAll("[data-for]")) f.hidden = f.dataset.for !== service;
}

function clearErrors(within) {
  for (const p of within.querySelectorAll(".field .wrong")) p.remove();
  for (const i of within.querySelectorAll("[aria-invalid]")) {
    i.removeAttribute("aria-invalid");
    i.setAttribute("aria-describedby", (i.getAttribute("aria-describedby") || "").split(" ").filter((id) => !id.endsWith("-wrong")).join(" "));
  }
}

function mark(input, wrong) {
  const p = make("p", "wrong", [wrong.text, wrong.next].filter(Boolean).join(" "));
  p.id = input.id + "-wrong";
  input.closest(".field").append(p);
  input.setAttribute("aria-invalid", "true");
  input.setAttribute("aria-describedby", [input.getAttribute("aria-describedby"), p.id].filter(Boolean).join(" "));
  input.focus(); // which reads the error aloud
}

async function openSettings() {
  inSettings = true;
  leftWrong = null;
  setText($("settings-title"), state.setup ? "Connect your bucket" : "Settings");
  $("setup-title").classList.toggle("unseen", state.setup);
  clearErrors(form);
  $("setup-error").hidden = $("save-anyway").hidden = true;
  for (const r of document.querySelectorAll('[name="theme"]')) r.checked = r.value === state.theme;
  navigate("forward", render);
  let s = {};
  try { s = await (await fetch("/api/settings")).json(); } catch { /* the form is empty then */ }
  form.elements.service.value = s.service || "r2";
  for (const [id, key] of [["account", "account"], ["region", "region"], ["endpoint", "endpoint"], ["bucket-name", "bucket"]]) $(id).value = s[key] || "";
  $("key").value = $("secret").value = "";
  for (const id of ["key", "secret"]) {
    $(id + "-help").hidden = !s.hasKey;
    $(id).setAttribute("aria-describedby", s.hasKey ? id + "-help" : "");
  }
  hideSecret();
  chooseService();
  (state.setup ? $("account") : form.querySelector('[name="service"]:checked')).focus();
}

function leaveSettings() {
  inSettings = false;
  $("secret").value = ""; // it stays nowhere, saved or not
  hideSecret();
}

function closeSettings() {
  navigate("backward", () => { leaveSettings(); render(); $("open-settings").focus(); });
}

function hideSecret() {
  $("secret").type = "password";
  $("show").setAttribute("aria-pressed", "false");
  setText($("show"), "Show");
}

$("show").addEventListener("click", () => {
  if ($("secret").type === "text") return hideSecret();
  $("secret").type = "text";
  $("show").setAttribute("aria-pressed", "true");
  setText($("show"), "Hide");
});

form.addEventListener("change", (e) => { if (e.target.name === "service") chooseService(); });
form.addEventListener("submit", (e) => { e.preventDefault(); save(false); });
$("save-anyway").addEventListener("click", () => save(true));

async function save(anyway) {
  clearErrors(form);
  $("setup-error").hidden = $("save-anyway").hidden = true;
  const values = { ...Object.fromEntries(new FormData(form)), saveAnyway: anyway };
  $("save").disabled = true;
  setText($("save"), anyway ? "Saving" : "Checking the bucket");
  const wrong = await call("setup", values);
  $("save").disabled = false;
  setText($("save"), "Check and save");
  if (!wrong) {
    const first = state.setup;
    await look(); // before the form closes, or it would open again
    if (inSettings) closeSettings();
    if (first) ($("new").hidden ? $("new-first") : $("new")).focus();
    return say(anyway ? "The settings are saved." : "The bucket can be used.");
  }
  if (!inSettings) { leftWrong = wrong; say(wrong.text); return render(); } // the list says it
  $("save-anyway").hidden = !wrong.code.startsWith("check-");
  let id = fieldOf[wrong.code];
  if (id === "endpoint" && values.service === "r2") id = "account";
  if (id) return mark($(id), wrong);
  $("setup-error").hidden = false;
  const text = [wrong.text, wrong.next].filter(Boolean).join(" ");
  setText($("setup-error").firstElementChild, text);
  say(text); // a box that only becomes visible is not read aloud
}

$("theme").addEventListener("change", async (e) => {
  document.documentElement.dataset.theme = state.theme = e.target.value;
  await call("theme", { name: e.target.value });
});

// A new space.

const dialog = $("create");

function openCreate() {
  leftWrong = null;
  clearErrors(dialog);
  $("name").value = "";
  dialog.showModal();
  $("name").focus();
}

$("new").addEventListener("click", openCreate);
$("new-first").addEventListener("click", openCreate);
$("create-cancel").addEventListener("click", () => dialog.close());
$("create-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  clearErrors(dialog);
  const name = $("name").value.trim();
  if (!name) return mark($("name"), { text: "The name is missing." });
  $("create-go").disabled = true;
  setText($("create-go"), "Creating");
  const wrong = await call("create", { name });
  $("create-go").disabled = false;
  setText($("create-go"), "Create");
  if (wrong && dialog.open) return mark($("name"), wrong);
  if (wrong) { leftWrong = wrong; say(wrong.text); return render(); } // it was closed meanwhile
  dialog.close();
  await look();
  say(name + " is ready.");
  rows.get(name)?.buttons.mount.focus();
});

$("open-settings").addEventListener("click", openSettings);
$("back").addEventListener("click", closeSettings);
$("space-back").addEventListener("click", closeSpace);
$("refresh").addEventListener("click", async () => { leftWrong = null; await call("refresh"); look(); });
$("hint-read").addEventListener("click", async () => { await call("hint"); look(); });
document.addEventListener("keydown", (e) => {
  if (e.key !== "Escape" || dialog.open) return;
  if (inSettings && !state.setup) closeSettings();
  else if (spaceView !== null) closeSpace();
});

// Looking costs nothing: the app has the state ready.

let timer;
async function look() {
  clearTimeout(timer);
  try {
    state = await (await fetch("/api/state")).json();
    render();
  } catch { /* the next time */ }
  if (!document.hidden) timer = setTimeout(look, 1000);
}
document.addEventListener("visibilitychange", () => { if (!document.hidden) look(); });
window.addEventListener("focus", () => look());
look();
