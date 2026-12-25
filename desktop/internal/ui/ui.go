// Package ui is what the window shows, and what it can ask for.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed page
var page embed.FS

// policy lets the page load only what is in this program.
const policy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Handler answers the window. There is no server: Wails hands over the requests of its own
// window, and nothing else can reach it.
func Handler() http.Handler {
	files, err := fs.Sub(page, "page")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(files))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", policy)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}

// Only is a middleware for Wails that answers everything with h. Without it the page could
// also call /wails/runtime: the clipboard, dialogs, the browser and more.
func Only(h http.Handler) func(http.Handler) http.Handler {
	return func(http.Handler) http.Handler { return h }
}
