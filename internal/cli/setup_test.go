package cli

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
)

func TestEndpoint(t *testing.T) {
	for text, want := range map[string]string{
		"https://a.example":             "https://a.example ",
		"a.example":                     "https://a.example ",
		"http://127.0.0.1:9000/":        "http://127.0.0.1:9000 ",
		"https://a.example/photos":      "https://a.example photos",
		"https://a.example/photos/2026": "",
		"https://me:word@a.example":     "",
		"https://a.example?x=1":         "",
		"ftp://a.example":               "",
		"https://":                      "",
		"https://a b":                   "",
	} {
		address, bucket, err := endpoint(text)
		if got := address + " " + bucket; err == nil && got != want || (err == nil) != (want != "") {
			t.Errorf("%q: %q, %v, want %q", text, got, err, want)
		}
		if err != nil && strings.Contains(err.Error(), "word") {
			t.Errorf("%q: %v", text, err)
		}
	}
}

func TestNoFUSEDevice(t *testing.T) {
	defer func(device, system string) { fuseDevice, goos = device, system }(fuseDevice, goos)
	fuseDevice = filepath.Join(t.TempDir(), "fuse")
	for system, want := range map[string]bool{"linux": true, "darwin": false} {
		goos = system
		if err := checkFUSE(); (err != nil) != want || want && !strings.Contains(err.Error(), "/dev/fuse is missing") {
			t.Errorf("%s: %v", system, err)
		}
	}
}

func TestConfigSetHidesSecret(t *testing.T) {
	t.Chdir(t.TempDir())
	var out, errb bytes.Buffer
	args := []string{"--config", filepath.Join(t.TempDir(), "c.yaml"), "--json", "config", "set", "storage.secret_access_key", "hush"}
	if code := Run(args, &out, &errb); code != ExitOK || strings.Contains(out.String()+errb.String(), "hush") {
		t.Errorf("code %d, %s%s", code, out.String(), errb.String())
	}
}

// A program shows each at the value that it is about.
func TestWhatIsWrong(t *testing.T) {
	for code, want := range map[string]string{
		"InvalidAccessKeyId": "check-key-id", "SignatureDoesNotMatch": "check-secret", "AccessDenied": "check-key", "Unauthorized": "check-key", "SlowDown": "check-connection",
	} {
		if got, text := whatIsWrong(fmt.Errorf("store: probe b: %w", minio.ErrorResponse{Code: code})); got != want || text == "" {
			t.Errorf("%s: %s, %q", code, got, text)
		}
	}
	if got, _ := whatIsWrong(errors.New("store: bucket b does not exist")); got != "check-bucket" {
		t.Error(got)
	}
	if got, _ := whatIsWrong(errors.New("dial tcp: no such host")); got != "check-connection" {
		t.Error(got)
	}
}
