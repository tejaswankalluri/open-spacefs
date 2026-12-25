package drive

import (
	"errors"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestNoSpace checks that Open does not make a space.
func TestNoSpace(t *testing.T) {
	b := newStore()
	c := testConfig(b, t.TempDir())
	ok(t, b.Delete(bg, metalog.RootKey("s")))
	if _, err := Open(bg, c); !errors.Is(err, metalog.ErrNoLog) {
		t.Fatalf("open: %v", err)
	}
	if n := len(objects(t, b)); n != 0 {
		t.Errorf("%d objects", n)
	}
}
