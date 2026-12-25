package spaces

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

func TestKindNames(t *testing.T) {
	seen := map[string]bool{}
	for k := Unknown; k <= Gone; k++ {
		if s := k.String(); seen[s] || s == "" {
			t.Errorf("%d: %q", int(k), s)
		} else {
			seen[s] = true
		}
	}
	if len(kinds) != int(Gone)+1 || Kind(99).String() != "Kind(99)" || (Info{}).Kind != Unknown {
		t.Error("names and kinds do not fit")
	}
}

func TestCombine(t *testing.T) {
	put := func(t *testing.T, dir, name string, data []byte) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	admitted, err := json.Marshal(localstate.Admitted{LogID: localstate.LogID(metalog.NewID()), At: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		make func(t *testing.T, dir string)
		used maybe.Bool
		gone bool // for a bucket without the drive
	}{
		{"never here", func(*testing.T, string) {}, maybe.No, false},
		{"a first mount failed", func(t *testing.T, dir string) { put(t, dir, localstate.UnsentFile, nil) }, maybe.No, false},
		{"used", func(t *testing.T, dir string) { put(t, dir, localstate.AdmittedFile, admitted) }, maybe.Yes, true},
		{"unreadable mark", func(t *testing.T, dir string) { put(t, dir, localstate.AdmittedFile, []byte("{}")) }, maybe.Unknown, true},
		{"changes without a mark", func(t *testing.T, dir string) { put(t, dir, localstate.SavedDir+"/x", nil) }, maybe.No, true},
		{"a log that cannot be read", func(t *testing.T, dir string) { put(t, dir, localstate.WALDir, nil) }, maybe.No, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "photos-1")
			c.make(t, dir)
			for k := Unknown; k < Gone; k++ {
				want := k
				if c.gone && (k == None || k == Old || k == OldLocked || k == Begun) {
					want = Gone
				}
				info := combine(Info{Name: "photos", Kind: k, HasOldFiles: maybe.Yes}, dir)
				if info.Kind != want || info.UsedHere != c.used || info.HasOldFiles != maybe.Yes || (info.Why != nil) != (want == Gone) {
					t.Errorf("%v: %+v, want %v", k, info, want)
				}
			}
		})
	}
}
