package daemonctl

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// listen plays a daemon that answers one call.
func listen(t *testing.T, answer func(control.Request, *json.Encoder)) *Entry {
	t.Helper()
	path := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		var req control.Request
		if err := json.NewDecoder(conn).Decode(&req); err != nil {
			t.Error(err)
		}
		answer(req, json.NewEncoder(conn))
	}()
	return &Entry{Space: "photos", Socket: path}
}

func TestCall(t *testing.T) {
	defer func(d time.Duration) { silence = d }(silence)
	silence = 500 * time.Millisecond

	t.Run("all of it", func(t *testing.T) {
		e := listen(t, func(req control.Request, out *json.Encoder) {
			if req.Call != control.CallStop || req.Wait != time.Minute {
				t.Errorf("request %+v", req)
			}
			for i := range int64(4) { // together longer than silence
				time.Sleep(200 * time.Millisecond)
				_ = out.Encode(control.Reply{Progress: &control.Progress{Phase: "upload", Done: i, Total: 4}})
			}
			_ = out.Encode(control.Reply{Result: json.RawMessage(`{"pending":3,"of a newer build":1}`), End: true})
		})
		var st control.Status
		n := 0
		err := e.Call(t.Context(), control.Request{Call: control.CallStop, Wait: time.Minute}, func(p control.Progress) { n++ }, &st)
		if err != nil || n != 4 || st.Pending != maybe.Exactly(3) {
			t.Errorf("%v, %d times progress, %+v", err, n, st)
		}
	})
	t.Run("the daemon says no", func(t *testing.T) {
		e := listen(t, func(_ control.Request, out *json.Encoder) {
			_ = out.Encode(control.Reply{Error: &messages.Message{Code: "files-open", Text: "Still in use."}, End: true})
		})
		var said *messages.Error
		if err := e.Call(t.Context(), control.Request{}, nil, nil); !errors.As(err, &said) || said.Code != "files-open" {
			t.Errorf("%v", err)
		}
	})
	t.Run("it dies", func(t *testing.T) {
		e := listen(t, func(_ control.Request, out *json.Encoder) { _ = out.Encode(control.Reply{}) })
		if err := e.Call(t.Context(), control.Request{}, nil, nil); !errors.Is(err, ErrNoAnswer) {
			t.Errorf("%v", err)
		}
	})
	t.Run("no result", func(t *testing.T) {
		e := listen(t, func(_ control.Request, out *json.Encoder) { _ = out.Encode(control.Reply{End: true}) })
		var st control.Status
		if err := e.Call(t.Context(), control.Request{}, nil, &st); !errors.Is(err, ErrNoAnswer) {
			t.Errorf("%v", err)
		}
	})
	t.Run("it is stuck", func(t *testing.T) {
		stuck := make(chan struct{})
		defer close(stuck)
		e := listen(t, func(control.Request, *json.Encoder) { <-stuck })
		if err := e.Call(t.Context(), control.Request{}, nil, nil); !errors.Is(err, ErrNoAnswer) {
			t.Errorf("%v", err)
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		silence = time.Minute
		stuck := make(chan struct{})
		defer close(stuck)
		e := listen(t, func(control.Request, *json.Encoder) { <-stuck })
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := e.Call(ctx, control.Request{}, nil, nil); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrNoAnswer) {
			t.Errorf("%v", err)
		}
	})
	t.Run("nobody there", func(t *testing.T) {
		for _, path := range []string{"", filepath.Join(t.TempDir(), "none")} {
			if err := (&Entry{Socket: path}).Call(t.Context(), control.Request{}, nil, nil); !errors.Is(err, ErrNoAnswer) {
				t.Errorf("%q: %v", path, err)
			}
		}
	})
}
