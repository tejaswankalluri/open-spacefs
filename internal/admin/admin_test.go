package admin

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
)

func TestReadyzAndStatus(t *testing.T) {
	s, err := New(Options{
		Addr:      "127.0.0.1:0",
		Version:   "test",
		Space:     "demo",
		Mount:     "/tmp/mp",
		Transport: "nfs",
		Mode:      "read-write",
		Stats: func() cache.Stats {
			return cache.Stats{Hits: 3, Misses: 1, BytesUsed: 100, Budget: 1000}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(t.Context())

	base := "http://" + s.Addr()
	resp, err := http.Get(base + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("readyz before MarkReady: %d", resp.StatusCode)
	}

	s.MarkReady()
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err = http.Get(base + "/readyz")
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			break
		}
		if resp != nil {
			resp.Body.Close()
		}
		if time.Now().After(deadline) {
			t.Fatal("readyz never became 200")
		}
		time.Sleep(10 * time.Millisecond)
	}

	resp, err = http.Get(base + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var snap Snapshot
	if err := json.Unmarshal(body, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Space != "demo" || snap.Cache.Hits != 3 || !snap.Ready {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestRejectNonLoopback(t *testing.T) {
	_, err := New(Options{Addr: "0.0.0.0:9"})
	if err == nil {
		t.Fatal("expected error for non-loopback")
	}
}
