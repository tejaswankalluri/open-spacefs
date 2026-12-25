package buildinfo

import (
	"runtime/debug"
	"testing"
)

func TestVersion(t *testing.T) {
	of := func(v string) *debug.BuildInfo { return &debug.BuildInfo{Main: debug.Module{Version: v}} }
	for _, c := range []struct {
		flag string
		info *debug.BuildInfo
		want string
	}{
		{"v1.0.0", of("v0.9.0"), "v1.0.0"},
		{"", of("v0.9.0"), "v0.9.0"},
		{"", of("(devel)"), "dev"},
		{"", of(""), "dev"},
		{"", nil, "dev"},
		{"v1.0.0", nil, "v1.0.0"},
	} {
		if got := version(c.flag, c.info); got != c.want {
			t.Errorf("%q, %+v: %q, want %q", c.flag, c.info, got, c.want)
		}
	}
}
