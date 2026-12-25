package spaces

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

const (
	oldFile  = "spaces/photos/files/a.manifest.json"
	oldBlock = "spaces/photos/blocks/ab"
)

var where = localstate.Address{Space: "photos"}

func open(t *testing.T, s *s3test.Server) store.Backend {
	t.Helper()
	b, err := store.OpenS3(s.Storage(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// refuse makes the nth request from now fail for good. It returns how many there were.
func refuse(s *s3test.Server, nth int64) *atomic.Int64 {
	n := new(atomic.Int64)
	s.Set(func(s *s3test.Server) {
		s.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
			if n.Add(1) != nth {
				return false
			}
			s3test.Error(w, http.StatusForbidden, "AccessDenied")
			return true
		}
	})
	return n
}

func TestDetect(t *testing.T) {
	for _, c := range []struct {
		name string
		keys []string
		root bool
		want Kind
		old  maybe.Bool
	}{
		{"nothing", nil, false, None, maybe.No},
		{"begun", []string{fence.Key("photos")}, false, Begun, maybe.No},
		{"old", []string{oldFile}, false, Old, maybe.Yes},
		{"only a block", []string{oldBlock}, false, Old, maybe.Yes},
		{"locked", []string{fence.Key("photos"), oldBlock}, false, OldLocked, maybe.Yes},
		{"no ROOT", []string{metalog.SegmentKey("photos", 1)}, false, Damaged, maybe.No},
		{"new", nil, true, V3, maybe.No},
		{"new beside old files", []string{oldFile}, true, V3, maybe.Yes},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := s3test.New(t, "")
			b := open(t, s)
			for _, k := range c.keys {
				s.Put(k, []byte("x"))
			}
			if c.root {
				if _, err := metalog.CreateRoot(t.Context(), b, "photos"); err != nil {
					t.Fatal(err)
				}
			}
			n := refuse(s, -1)
			info, err := Detect(t.Context(), b, t.TempDir(), where)
			if err != nil || info.Kind != c.want || info.HasOldFiles != c.old {
				t.Fatalf("%+v, %v", info, err)
			}
			// If any of the requests fails, nobody knows.
			for i := range n.Load() {
				refuse(s, i+1)
				if info, err := Detect(t.Context(), b, t.TempDir(), where); err == nil || info.Kind != Unknown {
					t.Errorf("without request %d: %+v, %v", i+1, info, err)
				}
			}
		})
	}
}

// A drive that somebody makes at this moment is not a damaged one.
func TestDetectDuringCreate(t *testing.T) {
	s := s3test.New(t, "")
	b := open(t, s)
	var made atomic.Bool
	s.Set(func(s *s3test.Server) {
		s.Before = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
			if strings.HasPrefix(r.URL.Query().Get("prefix"), metalog.Prefix("photos")) && !made.Swap(true) {
				if _, err := metalog.CreateRoot(r.Context(), b, "photos"); err != nil {
					t.Error(err)
				}
			}
			return false
		}
	})
	if info, err := Detect(t.Context(), b, t.TempDir(), where); err != nil || info.Kind != V3 {
		t.Errorf("%+v, %v", info, err)
	}
}

// Whatever request fails, there is never a drive without the fence, nothing that was there
// is lost, and Create can be repeated.
func TestCreateInterrupted(t *testing.T) {
	for i := int64(1); ; i++ {
		s := s3test.New(t, "")
		b := open(t, s)
		n := refuse(s, i)
		_, err := Create(t.Context(), b, "photos")
		_, _, fenced := s.Get(fence.Key("photos"))
		if _, _, root := s.Get(metalog.RootKey("photos")); root && !fenced {
			t.Fatalf("request %d: a drive without the fence", i)
		}
		done := n.Load() < i
		refuse(s, -1)
		info, again := Create(t.Context(), b, "photos")
		if again != nil || info.Kind != V3 {
			t.Fatalf("request %d: again: %+v, %v", i, info, again)
		}
		if done {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	s := s3test.New(t, "")
	s.Put(oldFile, []byte("x"))
	if info, err := Create(t.Context(), open(t, s), "photos"); err != nil || info.Kind != OldLocked {
		t.Errorf("%+v, %v", info, err)
	}
	if _, _, root := s.Get(metalog.RootKey("photos")); root {
		t.Error("a drive beside old files")
	}
	if _, _, ok := s.Get(oldFile); !ok {
		t.Error("the old file is gone")
	}
}
