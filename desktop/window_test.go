package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func script(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "program")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+text), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSandboxWorks(t *testing.T) {
	defer func(was string) { bwrap = was }(bwrap)
	t.Setenv("WEBKIT_DISABLE_SANDBOX_THIS_IS_DANGEROUS", "")
	for text, want := range map[string]bool{
		"exit 0": true,
		"echo 'bwrap: setting up uid map: Permission denied' >&2; exit 1":                             false,
		"echo 'bwrap: No permissions to create new namespace, likely because the kernel' >&2; exit 1": false,
		"echo 'bwrap: Creating new namespace failed: Operation not permitted' >&2; exit 1":            false,
		"echo 'something else' >&2; exit 1":                                                           true, // better a try than no window for a wrong reason
	} {
		if bwrap = script(t, text); sandboxWorks() != want {
			t.Errorf("%s: %v", text, !want)
		}
	}
	if bwrap = "/nowhere/bwrap"; sandboxWorks() {
		t.Error("works without bwrap")
	}
}

func TestTell(t *testing.T) {
	defer func(was string) { zenity = was }(zenity)
	said := filepath.Join(t.TempDir(), "said")
	zenity = script(t, `printf '%s\n' "$@" > `+said)
	tell(noWindow, noWindowText)
	data, err := os.ReadFile(said)
	if err != nil || !strings.Contains(string(data), "--text="+noWindowText) || !strings.Contains(string(data), "--no-markup") {
		t.Errorf("%s, %v", data, err)
	}
	// Nobody should learn from the app how to switch the sandbox off.
	if strings.Contains(noWindowText, "WEBKIT") || !strings.Contains(noWindowText, ".deb") {
		t.Error(noWindowText)
	}
}
