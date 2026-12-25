// Package admin serves the daemon's localhost status / pprof HTTP API (ADR-018).
package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
)

// Snapshot is the JSON body of GET /v1/status.
type Snapshot struct {
	Version    string      `json:"version"`
	Space      string      `json:"space"`
	MountPoint string      `json:"mountpoint"`
	PID        int         `json:"pid"`
	UptimeSec  float64     `json:"uptime_sec"`
	Transport  string      `json:"transport"`
	Mode       string      `json:"mode"`
	Ready      bool        `json:"ready"`
	Cache      cache.Stats `json:"cache"`
	// Pending is nil from a daemon that is older than this field.
	Pending *pipeline.Pending `json:"pending,omitempty"`
}

// StatsFunc returns the current cache stats (may be nil until cache is ready).
type StatsFunc func() cache.Stats

// Server is the loopback admin HTTP server.
type Server struct {
	addr      string
	version   string
	space     string
	mount     string
	transport string
	mode      string
	started   time.Time
	stats     StatsFunc
	pending   func() pipeline.Pending

	mu         sync.RWMutex
	ready      atomic.Bool
	httpServer *http.Server
	ln         net.Listener
}

// Options configures the admin server.
type Options struct {
	Addr      string // must be 127.0.0.1:port
	Version   string
	Space     string
	Mount     string
	Transport string
	Mode      string
	Stats     StatsFunc
}

// New creates an admin server. Call Start then MarkReady after mount.
func New(opts Options) (*Server, error) {
	if opts.Addr == "" {
		return nil, fmt.Errorf("admin: addr required")
	}
	host, _, err := net.SplitHostPort(opts.Addr)
	if err != nil {
		return nil, fmt.Errorf("admin: addr: %w", err)
	}
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return nil, fmt.Errorf("admin: addr must bind loopback, got %q", host)
	}
	return &Server{
		addr:      opts.Addr,
		version:   opts.Version,
		space:     opts.Space,
		mount:     opts.Mount,
		transport: opts.Transport,
		mode:      opts.Mode,
		started:   time.Now(),
		stats:     opts.Stats,
	}, nil
}

// Start begins serving. Non-blocking.
func (s *Server) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/v1/status", s.handleStatus)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("admin: listen %s: %w", s.addr, err)
	}
	s.ln = ln
	s.httpServer = &http.Server{Handler: mux}
	go func() { _ = s.httpServer.Serve(ln) }()
	return nil
}

// MarkReady flips /readyz to 200.
func (s *Server) MarkReady() { s.ready.Store(true) }

// SetMount updates mount metadata after the mount succeeds.
func (s *Server) SetMount(mount, transport, mode string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mount = mount
	s.transport = transport
	s.mode = mode
}

// SetStats replaces the stats provider (e.g. once cache is open).
func (s *Server) SetStats(fn StatsFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats = fn
}

// SetPending sets who knows what is not uploaded yet.
func (s *Server) SetPending(fn func() pipeline.Pending) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = fn
}

// Close shuts down the server.
func (s *Server) Close(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	return s.httpServer.Shutdown(ctx)
}

// Addr returns the listen address.
func (s *Server) Addr() string {
	if s.ln != nil {
		return s.ln.Addr().String()
	}
	return s.addr
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	snap := Snapshot{
		Version:    s.version,
		Space:      s.space,
		MountPoint: s.mount,
		PID:        os.Getpid(),
		UptimeSec:  time.Since(s.started).Seconds(),
		Transport:  s.transport,
		Mode:       s.mode,
		Ready:      s.ready.Load(),
	}
	fn, pending := s.stats, s.pending
	s.mu.RUnlock()
	if pending != nil {
		p := pending()
		snap.Pending = &p
	}
	if fn != nil {
		snap.Cache = fn()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}
