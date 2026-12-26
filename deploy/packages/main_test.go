package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPackageVersion(t *testing.T) {
	for v, want := range map[string][3]string{ // deb and rpm, Arch, Alpine
		"v1.2.3":               {"1.2.3", "1.2.3", "1.2.3"},
		"v0.1.0-5-gabc":        {"0.1.0+5+gabc", "0.1.0+5+gabc", "0.1.0_p5"},
		"v1.0.0-5-gabc-dirty":  {"1.0.0+5+gabc+dirty", "1.0.0+5+gabc+dirty", "1.0.0_p5"},
		"v1.0.0-rc1":           {"1.0.0~rc1", "1.0.0rc1", "1.0.0_rc1"},
		"v1.0.0-rc.1":          {"1.0.0~rc.1", "1.0.0rc.1", "1.0.0_rc1"},
		"v1.0.0-rc1-2-gabc":    {"1.0.0~rc1+2+gabc", "1.0.0rc1+2+gabc", "1.0.0_rc1_p2"},
		"v1.0.0-dirty":         {"1.0.0+dirty", "1.0.0+dirty", "1.0.0"},
		"v0.0.0-try":           {"0.0.0~try", "0.0.0try", "0.0.0_pre"},
		"v1.0.0-a-b":           {"1.0.0~a.b", "1.0.0a.b", "1.0.0_pre"},
		"dev":                  {},
		"v1/2":                 {},
		"v1.0.0 x":             {},
		"v1.0.0-x\nDepends: y": {},
		"":                     {},
	} {
		for i, kind := range []string{"deb", "archlinux", "apk"} {
			if got, err := packageVersion(kind, v); got != want[i] || (err != nil) != (want[i] == "") {
				t.Errorf("%s of %q: %q, %v", kind, v, got, err)
			}
		}
		if got, _ := packageVersion("rpm", v); got != want[0] {
			t.Errorf("rpm of %q: %q", v, got)
		}
	}
	// The other managers are asked in containers, by try.sh.
	if _, err := exec.LookPath("dpkg"); err != nil {
		t.Skip("needs dpkg")
	}
	for i := range inOrder[1:] {
		a, _ := packageVersion("deb", inOrder[i])
		b, _ := packageVersion("deb", inOrder[i+1])
		if err := exec.Command("dpkg", "--compare-versions", a, "lt", b).Run(); err != nil {
			t.Errorf("%s does not come before %s: %v", a, b, err)
		}
	}
}

var inOrder = []string{"v0.9.0", "v1.0.0-rc1", "v1.0.0-rc1-2-gabc", "v1.0.0-rc2", "v1.0.0", "v1.0.0-5-gabc", "v1.0.1"}

// What each package needs and where its files are, without building anything.
func TestDescribe(t *testing.T) {
	at := time.Unix(1_790_000_000, 0).UTC()
	content := []file{entry("/usr/bin/ospacefs", "a", 0o755, at), entry("LICENCES/LICENSE", "b", 0o644, at), entry("LICENCES/licenses/go/LICENSE", "c", 0o644, at)}
	for _, k := range kinds {
		for _, name := range []string{command, desktop} {
			if name == desktop && !k.app {
				continue
			}
			data, err := describe(k, name, "v1.2.3", "amd64", at, "/tmp/x", content)
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Depends, Conflicts, Provides []string
				Scripts                      map[string]string
				Contents                     []file
			}
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			what := k.nfpm + " " + name
			paths := map[string]file{}
			for _, f := range got.Contents {
				if !strings.HasPrefix(f.Path, "/usr/") && f.Path != "/etc/apparmor.d/ospacefs-desktop" || f.Info.MTime != "2026-09-21T14:13:20Z" {
					t.Errorf("%s: %+v", what, f)
				}
				paths[f.Path] = f
			}
			licence := "/usr/share/licenses/" + name + "/LICENSE"
			if k.nfpm == "deb" {
				licence = "/usr/share/doc/" + name + "/copyright"
			}
			if paths["/usr/bin/ospacefs"].Info.Mode != 0o755 || paths[licence].Source != "b" {
				t.Errorf("%s: %v", what, paths)
			}
			var own []string
			for path, f := range paths {
				if f.Type == "dir" {
					own = append(own, strings.TrimPrefix(path, "/usr/share/licenses/"+name))
				}
			}
			slices.Sort(own)
			if want := []string{"", "/licenses", "/licenses/go"}; k.nfpm == "rpm" && !slices.Equal(own, want) || k.nfpm != "rpm" && own != nil {
				t.Errorf("%s: it has the folders %q", what, own)
			}
			if !slices.Contains(got.Depends, "fuse3") {
				t.Errorf("%s does not need fuse3", what)
			}
			// Nobody who wants only the command gets anything of a window.
			window := regexp.MustCompile(`(?i)gtk|webkit|bubblewrap|xdg|applications|icons|apparmor|desktop`)
			if app := name == desktop; window.Match(data) != app || (len(got.Conflicts) == 1 && len(got.Provides) == 1) != app {
				t.Errorf("%s: %s", what, data)
			}
			_, profile := paths["/etc/apparmor.d/ospacefs-desktop"]
			if want := name == desktop && k.nfpm == "deb"; profile != want || (len(got.Scripts) > 0) != want {
				t.Errorf("%s: the profile is there: %v, scripts: %v", what, profile, got.Scripts)
			}
		}
	}
}

// Everything in the .deb of the app, and nothing else. It is not installed.
func TestPackages(t *testing.T) {
	if _, err := exec.LookPath("dpkg-deb"); err != nil || testing.Short() {
		t.Skip("needs dpkg-deb and builds the app")
	}
	if out, err := exec.Command("go", "run", nfpm, "--version").CombinedOutput(); err != nil {
		t.Skipf("needs nfpm, and Go looks for it in the network: %s", out)
	}
	t.Chdir("../..") // main runs there
	const version = "v1.2.3"
	at := time.Unix(1_790_000_000, 0).UTC()
	dir := t.TempDir()
	if _, err := build(version, at, dir, ""); err == nil {
		t.Error("there was no release")
	}
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	w := tar.NewWriter(z)
	for name, mode := range map[string]int64{"ospacefs": 0o755, "LICENSE": 0o644, "NOTICE": 0o644, "README.md": 0o644, "licenses/go/LICENSE": 0o644} {
		_ = w.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: "x/" + name, Mode: mode, Size: int64(len(name))})
		_, _ = w.Write([]byte(name))
	}
	w.Close()
	z.Close()
	for name, data := range map[string][]byte{"open-spacefs_" + version + "_linux_amd64.tar.gz": buf.Bytes(), "checksums.txt": []byte("0  other\n")} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const both = "_" + version + "_linux_amd64.deb"
	var first [][]byte
	for range 2 { // the second time gives the same, and no line twice
		files, err := build(version, at, dir, both)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) != 2 {
			t.Fatal(files)
		}
		for i, f := range files {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if len(first) == i {
				first = append(first, data)
			} else if !bytes.Equal(first[i], data) {
				t.Errorf("%s is not the same again", f)
			}
		}
	}
	sums, _ := os.ReadFile(filepath.Join(dir, "checksums.txt"))
	if !regexp.MustCompile(`^0  other\n[0-9a-f]{64}  open-spacefs` + both + `\n[0-9a-f]{64}  open-spacefs-desktop` + both + `\n$`).Match(sums) {
		t.Errorf("%s", sums)
	}
	check := exec.Command("sha256sum", "-c", "--ignore-missing", "checksums.txt")
	check.Dir = dir
	if out, err := check.CombinedOutput(); err != nil {
		t.Errorf("%s", out)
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
	for _, name := range []string{command, desktop} {
		file := filepath.Join(dir, name+both)
		allowed := `usr/|usr/bin/|usr/bin/ospacefs|usr/share/|usr/share/doc/|usr/share/doc/` + name + `/.*`
		want := map[string]string{"usr/bin/ospacefs": "-rwxr-xr-x"}
		doc := "usr/share/doc/" + name + "/"
		for _, f := range []string{"copyright", "NOTICE", "licenses/go/LICENSE"} {
			want[doc+f] = "-rw-r--r--"
		}
		control := "control md5sums"
		if name == desktop {
			allowed += `|usr/bin/ospacefs-desktop|etc/|etc/apparmor\.d/|etc/apparmor\.d/ospacefs-desktop|usr/share/applications/|usr/share/applications/` + appID + `\.desktop|usr/share/icons/|usr/share/icons/hicolor/(scalable/(apps/(` + appID + `\.svg)?)?)?`
			want["usr/bin/ospacefs-desktop"] = "-rwxr-xr-x"
			for _, f := range []string{"etc/apparmor.d/ospacefs-desktop", "usr/share/applications/" + appID + ".desktop", "usr/share/icons/hicolor/scalable/apps/" + appID + ".svg", doc + "app-licenses/github.com/wailsapp/wails/v3/LICENSE"} {
				want[f] = "-rw-r--r--"
			}
			control = "conffiles control md5sums postinst postrm triggers"
		}
		right := regexp.MustCompile(`^\./(` + allowed + `)$`)
		mode := regexp.MustCompile(`^(drwxr-xr-x|-rwxr-xr-x|-rw-r--r--)$`)
		for _, line := range strings.Split(strings.TrimSpace(deb("--contents", file)), "\n") {
			f := strings.Fields(line)
			if len(f) != 6 || !right.MatchString(f[5]) || f[1] != "root/root" || f[3]+" "+f[4] != at.Format("2006-01-02 15:04") || !mode.MatchString(f[0]) {
				t.Errorf("%s: %s", name, line)
				continue
			}
			if path := strings.TrimPrefix(f[5], "./"); want[path] == f[0] {
				delete(want, path)
			}
		}
		if len(want) > 0 {
			t.Errorf("%s lacks, or with other rights: %v", name, want)
		}
		for _, line := range []string{"Package: " + name + "\n", "Version: 1.2.3\n", "Architecture: amd64\n"} {
			if info := deb("--info", file); !strings.Contains(info, line) {
				t.Errorf("no %q in\n%s", line, info)
			}
		}
		root := t.TempDir()
		deb("--raw-extract", file, root)
		var parts []string
		entries, _ := os.ReadDir(root + "/DEBIAN")
		for _, e := range entries {
			parts = append(parts, e.Name())
		}
		if got := strings.Join(parts, " "); got != control {
			t.Errorf("%s: %s", name, got)
		}
		if data, err := os.ReadFile(root + "/usr/bin/ospacefs"); string(data) != "ospacefs" {
			t.Error("it is not the one of the release", err)
		}
		if name == command {
			continue
		}
		bin, err := buildinfo.ReadFile(root + "/usr/bin/ospacefs-desktop")
		if err != nil || bin.Main.Path != "github.com/tejaswankalluri/open-spacefs/desktop" {
			t.Errorf("%v, %v", bin, err)
		}
		if data, err := os.ReadFile(root + "/usr/bin/ospacefs-desktop"); !bytes.Contains(data, []byte("v1.2.3")) {
			t.Error("the app does not know its version", err)
		}
		if parser, err := exec.LookPath("apparmor_parser"); err == nil { // only reads it
			if out, err := exec.Command(parser, "-Q", "-K", root+"/etc/apparmor.d/ospacefs-desktop").CombinedOutput(); err != nil {
				t.Errorf("%v: %s", err, out)
			}
		}
		if check, err := exec.LookPath("desktop-file-validate"); err == nil {
			if out, err := exec.Command(check, root+"/usr/share/applications/"+appID+".desktop").CombinedOutput(); err != nil {
				t.Errorf("%s", out)
			}
		}
	}
}

// The profile is for the path at which the app is, and gives nothing but the one right.
func TestProfile(t *testing.T) {
	data, err := os.ReadFile("ospacefs-desktop.apparmor")
	if err != nil {
		t.Fatal(err)
	}
	rules := regexp.MustCompile(`(?m)^\s*#.*$`).ReplaceAllString(string(data), "")
	if !strings.Contains(rules, "profile ospacefs-desktop /usr/bin/ospacefs-desktop flags=(unconfined) {") || strings.Count(rules, ",") != 2 || !strings.Contains(rules, "userns,") {
		t.Errorf("%s", rules)
	}
}

// A file of somebody at the place of the link is no reason to fail.
func TestScriptLeavesFile(t *testing.T) {
	data, err := os.ReadFile("postinst")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, sub := range []string{"abi", "disable"} {
		if err := os.Mkdir(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	file := filepath.Join(dir, "disable/ospacefs-desktop")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("sh", "-c", strings.ReplaceAll(string(data), "/etc/apparmor.d", dir), "postinst", "configure").CombinedOutput()
	if got, _ := os.ReadFile(file); err != nil || string(got) != "x" {
		t.Errorf("%v: %s, %q", err, out, got)
	}
}

// The scripts run as root at each installation: they touch the profile and nothing else.
func TestScripts(t *testing.T) {
	for _, tt := range []struct {
		name, script, arg string
		abi, link         string // before
		want              string // the link afterwards
		loads             bool
	}{
		{"new AppArmor", "postinst", "configure", "4.0", "", "", true},
		{"old AppArmor", "postinst", "configure", "3.0", "", "../ospacefs-desktop", false},
		{"old AppArmor again", "postinst", "configure", "3.0", "../ospacefs-desktop", "../ospacefs-desktop", false},
		{"after an update of the system", "postinst", "configure", "4.0", "../ospacefs-desktop", "", true},
		{"switched off by somebody", "postinst", "configure", "4.0", "/etc/apparmor.d/ospacefs-desktop", "/etc/apparmor.d/ospacefs-desktop", true},
		{"AppArmor gets newer", "postinst", "triggered", "4.0", "../ospacefs-desktop", "", true},
		{"old AppArmor comes later", "postinst", "triggered", "3.0", "", "../ospacefs-desktop", false},
		{"no AppArmor", "postinst", "configure", "", "", "", false},
		{"not configure", "postinst", "abort-upgrade", "3.0", "", "", false},
		{"remove", "postrm", "remove", "3.0", "../ospacefs-desktop", "../ospacefs-desktop", false},
		{"purge", "postrm", "purge", "3.0", "../ospacefs-desktop", "", false},
		{"purge with a link of somebody", "postrm", "purge", "3.0", "/x", "/x", false},
		{"purge without anything", "postrm", "purge", "", "", "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data, err := os.ReadFile(tt.script)
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			dir := root + "/etc/apparmor.d"
			script := strings.ReplaceAll(string(data), "/etc/apparmor.d", dir)
			if tt.abi != "" {
				if err := os.MkdirAll(dir+"/abi", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dir+"/abi/"+tt.abi, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			link := dir + "/disable/ospacefs-desktop"
			if tt.link != "" {
				if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(tt.link, link); err != nil {
					t.Fatal(err)
				}
			}
			bin := root + "/bin"
			if err := os.Mkdir(bin, 0o755); err != nil {
				t.Fatal(err)
			}
			for name, text := range map[string]string{"aa-enabled": "exit 0", "apparmor_parser": `echo "$@" >> ` + root + "/loaded; exit 1"} {
				if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+text+"\n"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("sh", "-c", script, tt.script, tt.arg)
			cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin"}
			if out, err := cmd.CombinedOutput(); err != nil || len(out) > 0 {
				t.Errorf("%v: %s", err, out)
			}
			if got, _ := os.Readlink(link); got != tt.want {
				t.Errorf("the link goes to %q", got)
			}
			loaded, _ := os.ReadFile(root + "/loaded")
			want := ""
			if tt.loads {
				want = fmt.Sprintf("-r -T -W %s/ospacefs-desktop\n", dir)
			}
			if string(loaded) != want {
				t.Errorf("loaded %q", loaded)
			}
		})
	}
}
