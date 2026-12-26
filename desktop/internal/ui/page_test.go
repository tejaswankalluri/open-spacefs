package ui

import (
	"os"
	"strings"
	"testing"
	"time"
)

const manySpaces = `{"mounts":[
 {"space":"photos","alive":true,"mountpoint":"/home/me/OpenSpaceFS/photos","status":{"online":true,"pending":0}},
 {"space":"documents","alive":true,"mountpoint":"/home/me/OpenSpaceFS/documents","status":{"online":true,"pending":14,"cleanup":{"on":false,"waiting_bytes":1200000000}}},
 {"space":"notes","alive":true,"mountpoint":"/home/me/OpenSpaceFS/notes","status":{"online":true,"pending":1,"needs_you":[{"code":"cannot-upload","text":"A change of \"Plan.odt\" cannot be uploaded. It is kept on this computer.","next":"To save a copy or to give it up, see: ospacefs changes list notes"}]}},
 {"space":"videos","alive":true,"mountpoint":"/home/me/OpenSpaceFS/videos","status":{"online":false,"pending":3}}]}`

const manySizes = `{"spaces":["archive-2024","documents","music","notes","photos","videos"],"sizes":{
 "archive-2024":{"bytes":3120000000,"objects":900},"documents":{"bytes":412000000,"objects":100},"music":{"bytes":0,"objects":3},
 "notes":{"bytes":81200,"objects":4},"photos":{"bytes":18400000000,"objects":5000},"videos":{"bytes":52300000000,"objects":9000}}}`

func TestPageList(t *testing.T) {
	f := newFake(t)
	f.says("status", manySpaces)
	f.says("spaces list", manySizes)
	f.put("mount -- music", reply{Out: []byte(`{"about":"What does not work: <b>nothing</b>"}`), Wait: 4 * time.Second})
	a, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("6 spaces take 74 GB in the bucket")
	// The usage rings over the list say the same, as shares.
	p.until(`document.getElementById("g-mounted").querySelector("text").textContent === "4/6"`)
	for id, want := range map[string]string{"g-bucket": "74 GB", "g-synced": "1/4", "g-freed": "1.2 GB"} {
		if got := p.js(`document.getElementById("` + id + `").querySelector("text").textContent`); got != want {
			t.Errorf("%s: %q, want %q", id, got, want)
		}
	}
	if got := p.js(`document.getElementById("g-freed").hidden + " " + document.getElementById("g-freed").querySelector(".sub").textContent + " " + document.getElementById("g-freed").className`); got != "false cleanup is off gauge warn" {
		t.Errorf("freed ring: %q", got)
	}
	if got := p.js(`const g = document.getElementById("g-mounted").querySelector("svg"); g.getAttribute("role") + " " + g.getAttribute("aria-valuenow") + " " + g.getAttribute("aria-valuetext") + " " + g.querySelector("text").getAttribute("aria-hidden")`); got != "progressbar 67 Mounted: 4 of 6 spaces true" {
		t.Errorf("mounted ring semantics: %q", got)
	}
	// The cleanup of a space is switched on from its settings page, not from the list.
	if got := p.js(`document.querySelector(".space .cleanbtns") === null`); got != "true" {
		t.Errorf("cleanup buttons are in the list: %q", got)
	}
	f.says("cleanup documents --on", `{"on":true,"waiting_bytes":1200000000}`)
	f.says("status", strings.Replace(manySpaces, `"on":false`, `"on":true`, 1))
	p.js(`document.querySelector('button[title="Settings for documents"]').click()`)
	p.until(`!document.getElementById("space").hidden`)
	p.js(`[...document.querySelectorAll("#space-cleanup button")].find((b) => b.textContent === "Turn cleanup on").click()`)
	p.until(`document.getElementById("space-cleanup").textContent.includes("Cleanup is on")`)
	p.click("#space-back")
	p.until(`!document.getElementById("home").hidden && document.getElementById("space").hidden`)
	if got := f.calls("cleanup", "documents", "--on"); len(got) != 1 {
		t.Errorf("cleanup calls: %+v", got)
	}
	p.click("#hint-read")
	p.until(`document.getElementById("hint").hidden`)

	// With the keyboard only. The focus stays in the row while its buttons come and go.
	name := func() string { return p.js(`document.activeElement.textContent`) }
	p.js(`[...document.querySelectorAll(".does button:not([hidden])")].find((b) => b.textContent === "Mount music").focus()`)
	p.key("Enter", 13)
	p.until(`document.querySelector(".space[data-busy] h2")?.textContent === "music"`)
	if got := name(); got != "music" {
		t.Errorf("the focus is at %q", got)
	}
	p.picture("list")
	p.has("What does not work: <b>nothing</b>") // it is text, whatever is in it
	if p.js(`document.querySelector("#spaces b") === null`) != "true" {
		t.Error("a text became HTML")
	}
	if got := name(); got != "Mount music" {
		t.Errorf("the focus is at %q", got)
	}
	if got := p.js(`document.getElementById("said").textContent`); got != "music: Not mounted" { // the status is still the old one
		t.Errorf("said: %q", got)
	}
	f.fails("mount -- music", "offline", "No connection.", "")
	p.key("Enter", 13)
	p.has("No connection.")
	p.click(".space .wrong button") // Got it
	p.until(`!document.querySelector(".space .wrong, .space .about")`)
	if s := a.State().space("music"); s.Error != nil {
		t.Errorf("%+v", s.Error)
	}
	p.until(`document.activeElement.textContent === "Mount music"`)
	if p.js(`document.querySelectorAll("button:not([hidden])").length`) == "0" || p.js(`[...document.querySelectorAll("button")].every((b) => b.textContent.trim())`) != "true" {
		t.Error("a button has no name")
	}

	// Nothing is wider than the window, however long the names are.
	file, space, wrong := strings.Repeat("IMG_2026_", 12)+".jpg", strings.Repeat("a", 63), strings.Repeat("B", 63)
	f.says("spaces list", `{"spaces":["`+space+`"],"sizes":{"`+space+`":{"bytes":52300000000}}}`)
	f.says("status", strings.NewReplacer("Plan.odt", file, `"notes"`, `"`+space+`"`).Replace(manySpaces))
	f.fails("sync -- "+space, "failed", "No "+file, file)
	f.fails("create -- "+wrong, "bad-name", `"`+wrong+`" cannot be the name of a space.`, "")
	p.click("#refresh")
	p.has(`"` + file)
	p.js(`[...document.querySelectorAll(".does button:not([hidden])")].find((b) => b.textContent === "Sync now ` + space + `").click()`)
	p.has("No " + file)
	p.click("#new")
	p.until(`document.getElementById("create").open`)
	p.write(wrong)
	p.click("#create-go")
	p.has(wrong + `" cannot be the name`)
	for _, width := range []int{420, 700, 1000} {
		p.do("Emulation.setDeviceMetricsOverride", map[string]any{"width": width, "height": 700, "deviceScaleFactor": 1, "mobile": false}, nil)
		if got := p.js(`document.documentElement.scrollWidth > innerWidth`); got != "false" {
			t.Errorf("%d wide: something is outside", width)
		}
		if got := p.js(`document.getElementById("create").scrollWidth > document.getElementById("create").clientWidth`); got != "false" {
			t.Errorf("%d wide: something is outside of the dialog", width)
		}
	}
	p.quiet()
}

// quiet fails if the page complains, also about its own policy.
func (p *tab) quiet() {
	p.t.Helper()
	for _, log := range p.logs {
		if !strings.Contains(log, "status of 409") { // the answer with an error of ospacefs
			p.t.Errorf("the page complains: %s", log)
		}
	}
}

// All texts can be read in both looks, as WCAG AA wants it.
func TestPageContrast(t *testing.T) {
	f := newFake(t)
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("No spaces yet")
	const worst = `(() => {
	  const style = getComputedStyle(document.documentElement);
	  const light = (name) => {
	    const hex = style.getPropertyValue("--" + name).trim();
	    const c = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).map((v) => v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4);
	    return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
	  };
	  const bad = [];
	  const check = (a, b, least) => {
	    const [x, y] = [light(a), light(b)].sort((m, n) => n - m);
	    const got = (x + 0.05) / (y + 0.05);
	    if (!(got >= least)) bad.push(a + " on " + b + " " + got.toFixed(2));
	  };
	  for (const text of ["text", "quiet", "accent", "warn", "bad"]) check(text, "ground", 4.5);
	  for (const text of ["text", "quiet"]) for (const on of ["hover", "field", "good-ground", "bad-ground"]) check(text, on, 4.5);
	  check("on-accent", "accent", 4.5); check("on-accent", "accent-hover", 4.5);
	  check("edge", "ground", 3); check("edge", "field", 3);
	  return bad.join(", ");
	})()`
	ground := func() string { return p.js(`getComputedStyle(document.body).backgroundColor`) }
	p.dark(false)
	day := ground()
	if got := p.js(worst); got != "" {
		t.Errorf("light: %s", got)
	}
	p.dark(true) // it follows the system
	night := ground()
	if got := p.js(worst); got != "" || night == day {
		t.Errorf("dark: %s, %s", got, night)
	}

	// The switch goes before the system, and is remembered.
	p.click("#open-settings")
	p.has("Like the system")
	p.has("Open-SpaceFS v9")
	if p.js(`document.getElementById("command").hidden`) != "true" { // it is of the same version
		t.Error("the version of ospacefs is shown")
	}
	p.picture("settings")
	p.dark(true)
	p.click(`#theme input[value="light"]`)
	p.until(`getComputedStyle(document.body).backgroundColor === "` + day + `"`)
	p.dark(false)
	p.click(`#theme input[value="dark"]`)
	p.until(`getComputedStyle(document.body).backgroundColor === "` + night + `"`)
	p.do("Page.reload", nil, nil)
	p.has("No spaces yet")
	if ground() != night {
		t.Error("the look is forgotten")
	}
	p.quiet()
}

func TestPageCreate(t *testing.T) {
	f := newFake(t)
	f.fails("create", "bad-name", "\"Bad Name\" cannot be the name of a space.", "Use up to 63 characters: a to z, 0 to 9, and - between them.")
	a, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.click("#new-first")
	p.until(`document.activeElement.id === "name"`)
	p.write("Bad Name")
	p.key("Enter", 13)
	p.has("cannot be the name of a space. Use up to 63 characters")
	if p.js(`document.getElementById("name").getAttribute("aria-invalid") + document.getElementById("name").getAttribute("aria-describedby")`) != "truename-help name-wrong" {
		t.Error("the field does not say what is wrong")
	}
	p.picture("new-space")
	p.key("Escape", 27)
	p.until(`!document.getElementById("create").open`)
	f.says("create -- photos", `{"about":"Good to know."}`)
	f.says("spaces list", `{"spaces":["photos"],"sizes":{"photos":{"bytes":200}}}`)
	p.click("#new-first")
	p.until(`document.activeElement.id === "name"`)
	p.write("photos")
	p.key("Enter", 13)
	p.has("Good to know.")
	p.until(`document.activeElement.textContent === "Mount photos"`)
	if err := a.Create("photos"); codeOf(err) != "exists" {
		t.Error(err)
	}
	a.askNew() // as the menu of the icon does it
	p.until(`document.getElementById("create").open`)
	p.quiet()
}

func TestPageEmpty(t *testing.T) {
	f := newFake(t)
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("No spaces yet")
	p.picture("empty")
}

func TestPageSetup(t *testing.T) {
	f := newFake(t)
	f.says("config get", `{"storage.endpoint":"","storage.secret_access_key":""}`)
	f.fails("spaces list", "not-configured", "ospacefs does not know your bucket and its access key yet.", "Enter them with: ospacefs setup")
	f.fails("setup --stdin", "check-key", "The access key is refused: it or the secret is wrong, or it is not allowed to use this bucket.", "Nothing was saved.")
	a, url := serve(t, f)
	p := newBrowser(t).tab(url, 1000, 700)
	p.has("Connect your bucket")
	p.until(`document.activeElement.id === "account"`)
	p.picture("setup")
	p.write("0123456789abcdef0123456789abcdef")
	p.click("#bucket-name")
	p.write("my-files")
	p.click("#key")
	p.write("AKID")
	p.click("#secret")
	p.write("hush-hush")
	p.click("#save")
	p.has("The access key is refused")
	p.picture("setup-error")
	if got := p.js(`document.getElementById("said").textContent`); !strings.HasPrefix(got, "The access key is refused") {
		t.Errorf("said: %q", got)
	}
	if p.js(`document.getElementById("secret").type`) != "password" {
		t.Error("the secret can be seen")
	}
	f.fails("setup --stdin", "check-bucket", "There is no such bucket.", "Nothing was saved.")
	p.click("#save")
	p.has("There is no such bucket.")
	p.until(`document.activeElement.id === "bucket-name" && document.activeElement.getAttribute("aria-invalid") === "true"`)
	f.says("setup --stdin", `{"status":"unchecked"}`)
	f.says("config get", `{"storage.endpoint":"https://s3.example.com","storage.region":"x","storage.bucket":"my-files","storage.access_key_id":"***","storage.secret_access_key":"***"}`)
	f.says("spaces list", `{"spaces":[],"sizes":{}}`)
	p.click("#save-anyway")
	p.has("No spaces yet")
	if last := f.calls("setup"); len(last) != 3 || !strings.Contains(last[2].Stdin, `"secret_access_key":"hush-hush"`) || last[2].Args[3] != "--save-anyway" {
		t.Errorf("%q", last)
	}
	if got := p.js(`[...document.querySelectorAll("input")].some((i) => i.value.includes("hush")) + " " + (localStorage.length + sessionStorage.length) + location.search`); got != "false 0" {
		t.Errorf("the secret is still in the page: %s", got)
	}
	// The answer comes after the form was left.
	f.put("setup --stdin", reply{Out: []byte(`{"error":{"code":"check-bucket","text":"There is no such bucket.","next":"Nothing was saved."}}`), Code: 1, Wait: time.Second})
	p.click("#open-settings")
	p.until(`document.activeElement.name === "service"`)
	p.click("#secret")
	p.write("hush-again")
	p.click("#save")
	p.key("Escape", 27)
	p.until(`!document.getElementById("home").hidden && document.getElementById("secret").value === ""`)
	p.until(`!document.getElementById("list-error").hidden && document.getElementById("list-error").innerText.includes("There is no such bucket. Nothing was saved.")`)
	p.picture("setup-left")
	p.click("#refresh")
	p.until(`document.getElementById("list-error").hidden`)

	// The menu of the icon takes the form away, and the secret with it.
	p.click("#open-settings")
	p.until(`document.activeElement.name === "service"`)
	p.click("#secret")
	p.write("hush-again")
	a.askNew()
	p.until(`document.getElementById("create").open && document.getElementById("secret").value === ""`)
	p.key("Escape", 27)
	p.until(`!document.getElementById("create").open`)
	p.click("#open-settings")
	p.has("One is saved. Leave this empty to keep it.")
	if got := p.js(`["endpoint", "region", "bucket-name", "key", "secret"].map((id) => document.getElementById(id).value).join()`); got != "https://s3.example.com,x,my-files,," {
		t.Error(got)
	}
	p.key("Escape", 27)
	p.has("No spaces yet")
	p.quiet()
}

// An app that uses an ospacefs of another version says so.
func TestPageOtherVersion(t *testing.T) {
	f := newFake(t)
	f.says("version", `{"version":"v8<b>","interface":1}`)
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 420, 700)
	p.has("No spaces yet")
	p.click("#open-settings")
	p.has("Open-SpaceFS v9")
	p.has("It uses ospacefs v8<b>, which is at " + f.program())
	p.until(`document.getAnimations().every((a) => a.playState !== "running")`) // the view has slid in
	if p.js(`document.documentElement.scrollWidth > innerWidth`) != "false" {
		t.Error("something is outside")
	}
	p.js(`document.getElementById("version").scrollIntoView()`)
	p.picture("other-version")
	p.quiet()
}

// The picture for the README. It goes to docs/images, as app-light.png and app-dark.png.
func TestPageReadme(t *testing.T) {
	if os.Getenv("DESKTOP_PICTURES") == "" {
		t.Skip("only makes a picture")
	}
	f := newFake(t)
	f.says("status", `{"mounts":[
 {"space":"photos","alive":true,"mountpoint":"/home/me/OpenSpaceFS/photos","status":{"online":true,"pending":0}},
 {"space":"projects","alive":true,"mountpoint":"/home/me/OpenSpaceFS/projects","status":{"online":true,"pending":14}}]}`)
	f.says("spaces list", `{"spaces":["archive-2024","music","photos","projects"],"sizes":{
 "archive-2024":{"bytes":3120000000,"objects":900},"music":{"bytes":6240000000,"objects":800},
 "photos":{"bytes":18400000000,"objects":5000},"projects":{"bytes":412000000,"objects":100}}}`)
	_, url := serve(t, f)
	p := newBrowser(t).tab(url, 860, 480)
	p.do("Emulation.setDeviceMetricsOverride", map[string]any{"width": 860, "height": 480, "deviceScaleFactor": 2, "mobile": false}, nil)
	p.has("4 spaces take")
	p.click("#hint-read")
	p.until(`document.getElementById("hint").hidden`)
	p.picture("app")
}
