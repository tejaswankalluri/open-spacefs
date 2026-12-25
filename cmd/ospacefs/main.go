// Command ospacefs mounts drives. It is one program: for each mounted drive it starts itself
// again under the name ospacefsd, and then it is the daemon of that drive.
package main

import (
	"os"
	"path/filepath"

	"github.com/tejaswankalluri/open-spacefs/internal/buildinfo"
	"github.com/tejaswankalluri/open-spacefs/internal/cli"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonmain"
)

var version string // see buildinfo.Version

func main() {
	v := buildinfo.Version(version)
	if filepath.Base(os.Args[0]) == daemonctl.DaemonName {
		daemonmain.Main(v)
		return
	}
	cli.SetVersion(v)
	cli.Main()
}
