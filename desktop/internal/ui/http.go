package ui

import (
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed page
var page embed.FS

// policy lets the page load only what is in this program.
const policy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Handler answers the page. There is no server: Wails hands over the requests of its own
// window, and nothing else can reach it.
func (a *App) Handler() http.Handler {
	files, err := fs.Sub(page, "page")
	if err != nil {
		panic(err)
	}
	index, err := fs.ReadFile(files, "index.html")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(files))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		// With the theme in the page itself it does not flash in the wrong one.
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, strings.Replace(string(index), `data-theme="system"`, `data-theme="`+a.State().Theme+`"`, 1))
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		a.Watch()
		answer(w, a.State(), nil)
	})
	mux.HandleFunc("GET /api/settings", func(w http.ResponseWriter, r *http.Request) { answer(w, a.Settings(), nil) })

	named := func(f func(name string) error) http.HandlerFunc {
		return post(func(in struct{ Name string }) error { return f(in.Name) })
	}
	namedID := func(f func(name, id string) error) http.HandlerFunc {
		return post(func(in struct {
			Name string
			ID   string
		}) error {
			return f(in.Name, in.ID)
		})
	}
	mux.HandleFunc("POST /api/mount", named(a.Mount))
	mux.HandleFunc("POST /api/unmount", named(a.Unmount))
	mux.HandleFunc("POST /api/sync", named(a.Sync))
	mux.HandleFunc("POST /api/open", named(a.Open))
	mux.HandleFunc("POST /api/create", named(a.Create))
	mux.HandleFunc("POST /api/cleanup-on", named(a.CleanupOn))
	mux.HandleFunc("POST /api/cleanup-off", named(a.CleanupOff))
	mux.HandleFunc("POST /api/cleanup-now", named(a.CleanupNow))
	mux.HandleFunc("POST /api/cleanup-take", named(a.CleanupTake))
	mux.HandleFunc("POST /api/cleanup-clear-alarm", namedID(a.CleanupClearAlarm))
	mux.HandleFunc("POST /api/cleanup-seen", namedID(a.CleanupSeen))
	mux.HandleFunc("POST /api/dismiss", named(func(name string) error { a.Dismiss(name); return nil }))
	mux.HandleFunc("POST /api/theme", named(a.SetTheme))
	mux.HandleFunc("POST /api/hint", named(func(string) error { return a.HintRead() }))
	mux.HandleFunc("POST /api/refresh", named(func(string) error { a.Refresh(); return nil }))
	mux.HandleFunc("POST /api/setup", post(a.Save))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", policy)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

// post reads the body as JSON. Nothing of it is ever in an address or an error.
func post[T any](do func(T) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in T
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&in); err != nil {
			http.Error(w, "not what the app sends", http.StatusBadRequest)
			return
		}
		answer(w, struct{}{}, do(in))
	}
}

func answer(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if m := message(err); m != nil {
		w.WriteHeader(http.StatusConflict)
		v = map[string]any{"error": m}
	}
	_ = json.NewEncoder(w).Encode(v)
}

// Only is a middleware for Wails that answers everything with h. Without it the page could
// also call /wails/runtime: the clipboard, dialogs, the browser and more.
func Only(h http.Handler) func(http.Handler) http.Handler {
	return func(http.Handler) http.Handler { return h }
}
