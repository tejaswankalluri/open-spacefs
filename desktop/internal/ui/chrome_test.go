package ui

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// browser is a headless Chrome with an empty profile, which sees nothing of the desktop.
type browser struct {
	t    *testing.T
	ctx  context.Context
	conn *websocket.Conn
	id   int
	logs []string // what the page complains about
}

func newBrowser(t *testing.T) *browser {
	t.Helper()
	exe, err := exec.LookPath("google-chrome")
	if err != nil {
		t.Skip("no google-chrome on this computer")
	}
	home, err := os.MkdirTemp("", "chrome-")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	cmd := exec.CommandContext(ctx, exe, "--headless=new", "--remote-debugging-port=0", "--user-data-dir="+home+"/profile",
		"--no-first-run", "--no-default-browser-check", "--disable-gpu", "--disable-extensions", "--disable-sync",
		"--disable-background-networking", "--disable-component-update", "--password-store=basic", "--hide-scrollbars",
		"--proxy-server=127.0.0.1:1", "--proxy-bypass-list=127.0.0.1", "about:blank") // nothing from the network
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + home, "XDG_CONFIG_HOME=" + home, "XDG_CACHE_HOME=" + home, "XDG_RUNTIME_DIR=" + home, "TMPDIR=" + home, "LANG=en_GB.UTF-8", "TZ=UTC"}
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
		for range 20 { // its helpers may still write
			if os.RemoveAll(home) == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	var address string
	for range 300 {
		if data, err := os.ReadFile(home + "/profile/DevToolsActivePort"); err == nil {
			if port, path, ok := strings.Cut(strings.TrimSpace(string(data)), "\n"); ok {
				address = "ws://127.0.0.1:" + port + path
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if address == "" {
		t.Fatal("Chrome does not start")
	}
	conn, _, err := websocket.Dial(ctx, address, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetReadLimit(64 << 20)
	// Asked to close, it also ends its helpers, which would write into its folder again.
	t.Cleanup(func() {
		if conn.Write(ctx, websocket.MessageText, []byte(`{"id":1000000,"method":"Browser.close"}`)) == nil {
			_ = cmd.Wait()
		}
	})
	return &browser{t: t, ctx: ctx, conn: conn}
}

// tab is a page in it.
type tab struct {
	*browser
	session string
}

func (b *browser) tab(url string, width, height int) *tab {
	b.t.Helper()
	var target struct{ TargetID string }
	b.send("", "Target.createTarget", map[string]any{"url": "about:blank"}, &target)
	var att struct{ SessionID string }
	b.send("", "Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &att)
	p := &tab{b, att.SessionID}
	p.do("Runtime.enable", nil, nil)
	p.do("Log.enable", nil, nil)
	p.do("Emulation.setDeviceMetricsOverride", map[string]any{"width": width, "height": height, "deviceScaleFactor": 1, "mobile": false}, nil)
	p.do("Page.navigate", map[string]any{"url": url}, nil)
	return p
}

func (b *browser) send(session, method string, params, out any) {
	b.t.Helper()
	b.id++
	msg := map[string]any{"id": b.id, "method": method}
	if params != nil {
		msg["params"] = params
	}
	if session != "" {
		msg["sessionId"] = session
	}
	data, err := json.Marshal(msg)
	if err != nil {
		b.t.Fatal(err)
	}
	if err := b.conn.Write(b.ctx, websocket.MessageText, data); err != nil {
		b.t.Fatal(err)
	}
	for {
		_, data, err := b.conn.Read(b.ctx)
		if err != nil {
			b.t.Fatal(err)
		}
		var in struct {
			ID     int
			Method string
			Params json.RawMessage
			Result json.RawMessage
			Error  *struct{ Message string }
		}
		if err := json.Unmarshal(data, &in); err != nil {
			b.t.Fatal(err)
		}
		switch in.Method {
		case "Runtime.exceptionThrown", "Log.entryAdded", "Runtime.consoleAPICalled":
			b.logs = append(b.logs, string(in.Params))
		}
		if in.ID != b.id {
			continue
		}
		if in.Error != nil {
			b.t.Fatalf("%s: %s", method, in.Error.Message)
		}
		if out != nil {
			if err := json.Unmarshal(in.Result, out); err != nil {
				b.t.Fatal(err)
			}
		}
		return
	}
}

func (p *tab) do(method string, params, out any) {
	p.t.Helper()
	p.send(p.session, method, params, out)
}

// js returns the value of an expression as text.
func (p *tab) js(expression string) string {
	p.t.Helper()
	var out struct {
		Result           struct{ Value any }
		ExceptionDetails *struct{ Exception struct{ Description string } }
	}
	p.do("Runtime.evaluate", map[string]any{"expression": expression, "returnByValue": true, "awaitPromise": true}, &out)
	if out.ExceptionDetails != nil {
		p.t.Fatalf("%s: %s", expression, out.ExceptionDetails.Exception.Description)
	}
	return fmt.Sprint(out.Result.Value)
}

// until waits for an expression to be true.
func (p *tab) until(expression string) {
	p.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if p.js("(() => { try { return Boolean("+expression+") } catch { return false } })()") == "true" { // the page may not be there yet
			return
		}
		if time.Now().After(end) {
			p.t.Fatalf("not true: %s\nthe page: %s\nlogs: %s", expression, p.text(), p.logs)
		}
	}
}

func (p *tab) text() string { p.t.Helper(); return p.js("document.body.innerText") }

func (p *tab) has(text string) {
	p.t.Helper()
	data, _ := json.Marshal(text)
	p.until("document.body.innerText.includes(" + string(data) + ")")
}

// click uses the mouse, so that something that covers a button is noticed.
func (p *tab) click(selector string) {
	p.t.Helper()
	data, _ := json.Marshal(selector)
	find := "document.querySelector(" + string(data) + ")"
	p.until(find + "?.checkVisibility()")
	// A view or row that is still sliding in would move the target out from under the
	// mouse. (A busy spinner elsewhere does not hold the click up.)
	p.until("(() => { const e = " + find + "; return !e || document.getAnimations().every((a) => a.playState !== 'running' || !a.effect?.target || !(a.effect.target === e || a.effect.target.contains?.(e))); })()")
	var at struct{ X, Y float64 }
	if err := json.Unmarshal([]byte(p.js("(()=>{const e="+find+";e.scrollIntoView({block:'nearest'});const r=e.getBoundingClientRect();return JSON.stringify({x:r.x+r.width/2,y:r.y+r.height/2})})()")), &at); err != nil {
		p.t.Fatal(err)
	}
	for _, kind := range []string{"mousePressed", "mouseReleased"} {
		p.do("Input.dispatchMouseEvent", map[string]any{"type": kind, "x": at.X, "y": at.Y, "button": "left", "clickCount": 1}, nil)
	}
}

func (p *tab) write(text string) {
	p.t.Helper()
	p.do("Input.insertText", map[string]any{"text": text}, nil)
}

func (p *tab) key(key string, code int) {
	p.t.Helper()
	down := map[string]any{"type": "rawKeyDown", "key": key, "code": key, "windowsVirtualKeyCode": code}
	if key == "Enter" {
		down["type"], down["text"] = "keyDown", "\r"
	}
	p.do("Input.dispatchKeyEvent", down, nil)
	p.do("Input.dispatchKeyEvent", map[string]any{"type": "keyUp", "key": key, "code": key, "windowsVirtualKeyCode": code}, nil)
}

func (p *tab) dark(dark bool) {
	p.t.Helper()
	value := "light"
	if dark {
		value = "dark"
	}
	p.do("Emulation.setEmulatedMedia", map[string]any{"features": []map[string]string{{"name": "prefers-color-scheme", "value": value}}}, nil)
}

// picture writes a PNG into the folder that DESKTOP_PICTURES names, if it does.
func (p *tab) picture(name string) {
	p.t.Helper()
	dir := os.Getenv("DESKTOP_PICTURES")
	if dir == "" {
		return
	}
	for _, dark := range []bool{false, true} {
		p.dark(dark)
		look := map[bool]string{false: "light", true: "dark"}[dark]
		time.Sleep(200 * time.Millisecond) // the colours of buttons change slowly
		var out struct{ Data string }
		p.do("Page.captureScreenshot", map[string]any{"format": "png"}, &out)
		data, err := base64.StdEncoding.DecodeString(out.Data)
		if err != nil {
			p.t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+"-"+look+".png"), data, 0o644); err != nil {
			p.t.Fatal(err)
		}
	}
	p.dark(false)
}

// serve runs an App with the fake, and its page where Chrome can see it.
func serve(t *testing.T, f *fake) (*App, string) {
	t.Helper()
	a := New([]string{f.program()}, t.TempDir())
	a.Version = "v9" // like the fake
	a.open = func(folder string) error { f.t.Logf("open %s", folder); return nil }
	run(t, a)
	s := httptest.NewServer(a.Handler())
	t.Cleanup(s.Close)
	return a, s.URL
}

func run(t *testing.T, a *App) {
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { a.Run(ctx); close(ended) }()
	t.Cleanup(func() { cancel(); <-ended })
}
