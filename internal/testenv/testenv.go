// Package testenv keeps tests away from the settings, drives and bucket of whoever runs
// them.
package testenv

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Run is m.Run for packages whose tests run commands of ospacefs, in this process or in
// another one. HOME and the XDG folders are empty ones, no variable has settings, and the
// working folder is empty too, as ospacefs loads a .env that is there.
func Run(m *testing.M) (code int) {
	dir, err := os.MkdirTemp("", "ospx-") // short, for sockets
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		for _, prefix := range []string{"SPACEFS_", "AWS_", "R2_"} {
			if strings.HasPrefix(name, prefix) {
				os.Unsetenv(name)
			}
		}
	}
	for name, sub := range map[string]string{
		"HOME": "home", "XDG_CONFIG_HOME": "config", "XDG_STATE_HOME": "state", "XDG_CACHE_HOME": "cache",
		"XDG_DATA_HOME": "data", "XDG_RUNTIME_DIR": "run", "PWD": "work",
	} {
		sub = filepath.Join(dir, sub)
		if err := os.Mkdir(sub, 0o700); err != nil {
			panic(err)
		}
		os.Setenv(name, sub)
	}
	if err := os.Chdir(filepath.Join(dir, "work")); err != nil {
		panic(err)
	}
	return m.Run()
}
