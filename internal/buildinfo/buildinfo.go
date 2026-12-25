// Package buildinfo says which version of ospacefs this is.
package buildinfo

import (
	"cmp"
	"runtime/debug"
)

// Version returns flag, which a build sets with -ldflags "-X main.version=v1.2.3". Without
// it, it returns the version that go install was given.
func Version(flag string) string {
	info, _ := debug.ReadBuildInfo()
	return version(flag, info)
}

func version(flag string, info *debug.BuildInfo) string {
	if info == nil || info.Main.Version == "(devel)" {
		return cmp.Or(flag, "dev")
	}
	return cmp.Or(flag, info.Main.Version, "dev")
}
