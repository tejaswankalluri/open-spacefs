// Command ospacefsd is only the daemon. ospacefs has it in it and does not need this
// program; it is here for scripts.
package main

import (
	"github.com/tejaswankalluri/open-spacefs/internal/buildinfo"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonmain"
)

var version string // see buildinfo.Version

func main() { daemonmain.Main(buildinfo.Version(version)) }
