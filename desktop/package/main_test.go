package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestDebVersion(t *testing.T) {
	for v, want := range map[string]string{"v1.2.3": "1.2.3", "v0.1.0-5-gabc": "0.1.0+5+gabc", "v1.0.0-5-gabc-dirty": "1.0.0+5+gabc+dirty", "v1.0.0-rc1": "1.0.0~rc1", "v1.0.0-rc1-2-gabc": "1.0.0~rc1+2+gabc", "v1.0.0-dirty": "1.0.0+dirty", "dev": "", "v1/2": "", "": ""} {
		if got, err := debVersion(v); got != want || (err != nil) != (want == "") {
			t.Errorf("%q: %q, %v", v, got, err)
		}
	}
	if _, err := exec.LookPath("dpkg"); err != nil {
		t.Skip("needs dpkg")
	}
	order := []string{"v0.9.0", "v1.0.0-rc1", "v1.0.0-rc1-2-gabc", "v1.0.0-rc2", "v1.0.0", "v1.0.0-5-gabc", "v1.0.1"}
	for i := range order[1:] {
		a, _ := debVersion(order[i])
		b, _ := debVersion(order[i+1])
		if err := exec.Command("dpkg", "--compare-versions", a, "lt", b).Run(); err != nil {
			t.Errorf("%s does not come before %s: %v", a, b, err)
		}
	}
}

// Everything in the package, and nothing else. It is not installed.
func TestPackage(t *testing.T) {
	if _, err := exec.LookPath("dpkg-deb"); err != nil || testing.Short() {
		t.Skip("needs dpkg-deb and builds the app")
	}
	if err := os.Chdir(".."); err != nil { // main runs there
		t.Fatal(err)
	}
	defer os.Chdir("package")
	const version = "v1.2.3"
	at := time.Unix(1_790_000_000, 0).UTC()
	dist, out := t.TempDir(), t.TempDir()
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	w := tar.NewWriter(z)
	for name, mode := range map[string]int64{"ospacefs": 0o755, "LICENSE": 0o644, "NOTICE": 0o644, "README.md": 0o644, "licenses/go/LICENSE": 0o644} {
		_ = w.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: "x/" + name, Mode: mode, Size: int64(len(name))})
		_, _ = w.Write([]byte(name))
	}
	w.Close()
	z.Close()
	if err := os.WriteFile(filepath.Join(dist, "open-spacefs_"+version+"_linux_amd64.tar.gz"), buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := build(version, "amd64", at, dist, out)
	if err != nil {
		t.Fatal(err)
	}
	deb := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("dpkg-deb", args...)
		cmd.Env = append(os.Environ(), "TZ=UTC", "LC_ALL=C")
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", args, data)
		}
		return string(data)
	}

	allowed := regexp.MustCompile(`^\./(|usr/|usr/bin/(ospacefs|ospacefs-desktop)?|etc/|etc/apparmor\.d/(ospacefs-desktop)?|usr/share/|usr/share/applications/(` + id + `\.desktop)?|usr/share/icons/(hicolor/(scalable/(apps/(` + id + `\.svg)?)?)?)?|usr/share/doc/(open-spacefs-desktop/.*)?)$`)
	files := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(deb("--contents", file)), "\n") {
		f := strings.Fields(line)
		files[f[5]] = f[0]
		if !allowed.MatchString(f[5]) || f[1] != "root/root" || !strings.HasPrefix(line[strings.Index(line, f[3]):], at.Format("2006-01-02 15:04")) || !regexp.MustCompile(`^(drwxr-xr-x|-rwxr-xr-x|-rw-r--r--)$`).MatchString(f[0]) {
			t.Errorf("%s", line)
		}
	}
	doc := "./usr/share/doc/open-spacefs-desktop/"
	for name, mode := range map[string]string{
		"./usr/bin/ospacefs": "-rwxr-xr-x", "./usr/bin/ospacefs-desktop": "-rwxr-xr-x", "./etc/apparmor.d/ospacefs-desktop": "-rw-r--r--",
		"./usr/share/applications/" + id + ".desktop": "-rw-r--r--", "./usr/share/icons/hicolor/scalable/apps/" + id + ".svg": "-rw-r--r--",
		doc + "copyright": "-rw-r--r--", doc + "NOTICE": "-rw-r--r--", doc + "licenses/go/LICENSE": "-rw-r--r--", doc + "licenses/github.com/wailsapp/wails/v3/LICENSE": "-rw-r--r--",
	} {
		if files[name] != mode {
			t.Errorf("%s: %q", name, files[name])
		}
	}

	info := deb("--info", file)
	for _, want := range []string{"Package: open-spacefs-desktop\n", "Version: 1.2.3\n", "libwebkitgtk-6.0-4", "bubblewrap", "fuse3"} {
		if !strings.Contains(info, want) {
			t.Errorf("no %q in\n%s", want, info)
		}
	}
	root := t.TempDir()
	deb("--raw-extract", file, root)
	scripts, _ := filepath.Glob(root + "/DEBIAN/*")
	if got := strings.ReplaceAll(strings.Join(scripts, " "), root+"/DEBIAN/", ""); got != "conffiles control postinst" {
		t.Error(got)
	}
	if out, err := exec.Command("sh", "-n", root+"/DEBIAN/postinst").CombinedOutput(); err != nil {
		t.Errorf("%s", out)
	}
	for _, line := range strings.Split(string(postinst), "\n") { // it loads the profile, and does nothing else
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") && !regexp.MustCompile(`^(set -e|if \[ "\$1" = configure \] && aa-enabled --quiet 2>/dev/null; then|apparmor_parser -r -T -W /etc/apparmor\.d/ospacefs-desktop \|\| true|fi)$`).MatchString(line) {
			t.Errorf("the script has %q", line)
		}
	}
	bin, err := buildinfo.ReadFile(root + "/usr/bin/ospacefs-desktop")
	if err != nil || bin.Main.Path != "github.com/tejaswankalluri/open-spacefs/desktop" {
		t.Errorf("%v, %v", bin, err)
	}
	if data, err := os.ReadFile(root + "/usr/bin/ospacefs"); string(data) != "ospacefs" {
		t.Error("it is not the one of the release", err)
	}
	if parser, err := exec.LookPath("apparmor_parser"); err == nil { // only reads it
		if out, err := exec.Command(parser, "-Q", "-K", root+"/etc/apparmor.d/ospacefs-desktop").CombinedOutput(); err != nil {
			t.Errorf("%v: %s", err, out)
		}
	}
	// The profile is for the path at which the app is, and gives nothing but the one right.
	rules := regexp.MustCompile(`(?m)^\s*#.*$`).ReplaceAllString(string(profile), "")
	if !strings.Contains(rules, "profile ospacefs-desktop /usr/bin/ospacefs-desktop flags=(unconfined) {") || strings.Count(rules, ",") != 2 || !strings.Contains(rules, "userns,") {
		t.Errorf("%s", rules)
	}
	if check, err := exec.LookPath("desktop-file-validate"); err == nil {
		if out, err := exec.Command(check, root+"/usr/share/applications/"+id+".desktop").CombinedOutput(); err != nil {
			t.Errorf("%s", out)
		}
	}
}
