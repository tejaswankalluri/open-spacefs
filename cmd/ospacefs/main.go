package main

import (
	"github.com/tejaswankalluri/open-spacefs/internal/cli"
)

var version = "dev"

func main() {
	cli.SetVersion(version)
	cli.Main()
}
