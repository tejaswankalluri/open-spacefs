// Command packages builds the packages of a release for the package managers of Linux: .deb,
// .rpm, .pkg.tar.zst for Arch, and .apk for Alpine. There is one with only the command, and
// one with the app that has the command too. The command in them is exactly that of the
// archives of the release. The same source and the same Go give the same bytes, and nothing
// here needs root. "make packages" runs it.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	command = "open-spacefs"
	desktop = "open-spacefs-desktop"
	appID   = "io.github.tejaswankalluri.OpenSpaceFS"
	appTags = "purego,production"
	project = "https://github.com/tejaswankalluri/open-spacefs"

	// The program that writes the packages. It runs on its own, so that go.mod has nothing of
	// it. Go checks it against its public list of checksums.
	nfpm = "github.com/goreleaser/nfpm/v2/cmd/nfpm@v2.49.2"
)

//go:embed ospacefs-desktop.apparmor postinst postrm io.github.tejaswankalluri.OpenSpaceFS.desktop
var own embed.FS

func main() {
	version := flag.String("version", "", "version, like v1.2.3")
	at := flag.Int64("time", 0, "time of all files, in seconds since 1970")
	dir := flag.String("dir", "", "folder with the files that make release has built. The packages are put there too, and their checksums")
	only := flag.String("only", "", "build only the packages whose name has this in it")
	flag.Parse()
	files, err := build(*version, time.Unix(*at, 0).UTC(), *dir, *only)
	if err != nil {
		fmt.Fprintln(os.Stderr, "packages:", err)
		os.Exit(1)
	}
	for _, f := range files {
		fmt.Println(f)
	}
}

// A kind is a kind of package.
type kind struct {
	nfpm string // what nfpm calls it
	ext  string
	app  bool // whether there is one with the app
	// What the packages need. Names of libraries work in all systems that use .rpm.
	depends, appDepends []string
}

var kinds = []kind{
	{
		nfpm: "deb", ext: ".deb", app: true, depends: []string{"fuse3", "ca-certificates"},
		appDepends: []string{"libc6", "libgtk-4-1", "libwebkitgtk-6.0-4", "bubblewrap", "xdg-utils"},
	},
	{
		nfpm: "rpm", ext: ".rpm", app: true, depends: []string{"fuse3", "ca-certificates"},
		appDepends: []string{"libgtk-4.so.1()(64bit)", "libwebkitgtk-6.0.so.4()(64bit)", "bubblewrap", "xdg-utils"},
	},
	{
		nfpm: "archlinux", ext: ".pkg.tar.zst", app: true, depends: []string{"fuse3", "ca-certificates"},
		appDepends: []string{"gtk4", "webkitgtk-6.0", "bubblewrap", "xdg-utils"},
	},
	// The app needs glibc, which Alpine does not have.
	{nfpm: "apk", ext: ".apk", depends: []string{"fuse3", "ca-certificates"}},
}

var (
	versions = regexp.MustCompile(`^v?([0-9]+(?:\.[0-9]+)*)(?:-([0-9A-Za-z.-]+?))??(?:-([0-9]+)-g([0-9a-f]+))?(-dirty)?$`)
	apkPre   = regexp.MustCompile(`^(alpha|beta|pre|rc)\.?([0-9]*)$`)
)

// packageVersion makes the version of a package out of what git describe says: v0.1.0-5-gabc
// comes after 0.1.0 and before 0.1.1, and v1.0.0-rc1 before 1.0.0. Each package manager has
// its own way to say that.
func packageVersion(kind, version string) (string, error) {
	m := versions.FindStringSubmatch(version)
	if m == nil {
		return "", fmt.Errorf("%q cannot be the version of a package", version)
	}
	v, pre, commits, hash, dirty := m[1], m[2], m[3], m[4], m[5]
	if kind == "apk" {
		if p := apkPre.FindStringSubmatch(pre); p != nil {
			v += "_" + p[1] + p[2]
		} else if pre != "" {
			v += "_pre"
		}
		if commits != "" {
			v += "_p" + commits
		}
		return v, nil
	}
	if pre != "" {
		if kind != "archlinux" { // where 1.0.0rc1 comes before 1.0.0, and ~ is not known
			v += "~"
		}
		v += strings.ReplaceAll(pre, "-", ".")
	}
	if commits != "" {
		v += "+" + commits + "+g" + hash
	}
	return v + strings.ReplaceAll(dirty, "-", "+"), nil
}

// A file is one in a package.
type file struct {
	Path   string `json:"dst"`
	Source string `json:"src,omitempty"`
	Type   string `json:"type,omitempty"`
	Info   struct {
		Mode  int    `json:"mode"`
		MTime string `json:"mtime"`
	} `json:"file_info"`
}

// build makes the packages in the folder dir, and adds them to the checksums that are there.
func build(version string, at time.Time, dir, only string) ([]string, error) {
	if _, err := packageVersion("deb", version); err != nil {
		return nil, err
	}
	sumFile := filepath.Join(dir, "checksums.txt")
	sums, err := os.ReadFile(sumFile)
	if err != nil {
		return nil, fmt.Errorf("the files of the release have to be built first: %w", err)
	}
	tmp, err := os.MkdirTemp("", "packages-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)

	var jobs []func() error
	var files []string
	for _, arch := range []string{"amd64", "arm64"} {
		staged := sync.OnceValues(func() ([]file, error) { return stageCommand(filepath.Join(tmp, command, arch), version, arch, at, dir) })
		stagedApp := sync.OnceValues(func() ([]file, error) { return stageApp(filepath.Join(tmp, desktop, arch), version, arch, at) })
		for _, k := range kinds {
			for _, name := range []string{command, desktop} {
				out := fmt.Sprintf("%s_%s_linux_%s%s", name, version, arch, k.ext)
				if name == desktop && !k.app || !strings.Contains(out, only) {
					continue
				}
				files = append(files, filepath.Join(dir, out))
				jobs = append(jobs, func() error {
					content, err := staged()
					if err != nil {
						return err
					}
					if name == desktop {
						app, err := stagedApp()
						if err != nil {
							return err
						}
						content = slices.Concat(content, app)
					}
					config := filepath.Join(tmp, out+".json")
					data, err := describe(k, name, version, arch, at, tmp, content)
					if err != nil {
						return err
					}
					if err := os.WriteFile(config, data, 0o644); err != nil {
						return err
					}
					return run(".", nil, "go", "run", nfpm, "package", "--config", config, "--packager", k.nfpm, "--target", filepath.Join(dir, out))
				})
			}
		}
	}
	if len(jobs) == 0 {
		return nil, fmt.Errorf("no package has %q in its name", only)
	}
	for name, mode := range map[string]os.FileMode{"postinst": 0o755, "postrm": 0o755, "ospacefs-desktop.apparmor": 0o644, appID + ".desktop": 0o644} {
		data, err := own.ReadFile(name)
		if err == nil {
			err = os.WriteFile(filepath.Join(tmp, name), data, mode)
		}
		if err != nil {
			return nil, err
		}
	}
	errs := make([]error, len(jobs))
	var wait sync.WaitGroup
	room := make(chan struct{}, 4)
	for i, job := range jobs {
		wait.Go(func() {
			room <- struct{}{}
			defer func() { <-room }()
			errs[i] = job()
		})
	}
	wait.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	text := string(sums)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		base := filepath.Base(f)
		text = regexp.MustCompile(`(?m)^.*  `+regexp.QuoteMeta(base)+`\n`).ReplaceAllString(text, "")
		text += fmt.Sprintf("%x  %s\n", sha256.Sum256(data), base)
	}
	return files, os.WriteFile(sumFile, []byte(text), 0o644)
}

// describe writes what nfpm has to know.
func describe(k kind, name, version, arch string, at time.Time, tmp string, content []file) ([]byte, error) {
	v, err := packageVersion(k.nfpm, version)
	if err != nil {
		return nil, err
	}
	summary := "Folders whose files are kept in your own bucket"
	text := `Open-SpaceFS shows a bucket of Cloudflare R2, or of another service that works
like Amazon S3, as folders on this computer. This is the command ospacefs for
the terminal.`
	config := map[string]any{
		"name": name, "arch": arch, "platform": "linux", "version": v, "version_schema": "none", "mtime": at.Format(time.RFC3339),
		"maintainer": "The Open-SpaceFS Authors <tejaswankalluri@users.noreply.github.com>",
		"homepage":   project, "license": "Apache-2.0", "section": "utils", "priority": "optional", "disable_globbing": true,
		"depends": k.depends,
		"deb":     map[string]any{"compression": "xz"},
		"rpm":     map[string]any{"compression": "xz", "buildhost": "localhost", "summary": summary},
	}
	if name == desktop {
		text = `Open-SpaceFS shows a bucket of Cloudflare R2, or of another service that works
like Amazon S3, as folders on this computer. This is the app with a window. The
command ospacefs for the terminal is in this package too.`
		config["depends"] = slices.Concat(k.depends, k.appDepends)
		config["recommends"] = []string{"zenity"}
		// Both packages have the command, so only one of them can be there.
		config["conflicts"] = []string{command}
		config["replaces"] = []string{command}
		same := map[string]string{"deb": command + " (= " + v + ")", "rpm": command + " = " + v, "archlinux": command + "=" + v}
		config["provides"] = []string{same[k.nfpm]}
		// Only Ubuntu needs the profile, and Debian can have it.
		if k.nfpm == "deb" {
			content = append(slices.Clone(content), entry("/etc/apparmor.d/ospacefs-desktop", filepath.Join(tmp, "ospacefs-desktop.apparmor"), 0o644, at))
			content[len(content)-1].Type = "config"
			config["scripts"] = map[string]string{"postinstall": filepath.Join(tmp, "postinst"), "postremove": filepath.Join(tmp, "postrm")}
			config["deb"].(map[string]any)["triggers"] = map[string]any{"interest_noawait": []string{"/etc/apparmor.d/abi"}}
		}
		content = append(slices.Clone(content), entry("/usr/share/applications/"+appID+".desktop", filepath.Join(tmp, appID+".desktop"), 0o644, at))
	}
	if k.nfpm == "deb" || k.nfpm == "rpm" {
		text = summary + "\n" + text
	} else {
		text = summary
	}
	config["description"] = text
	// Where each system wants to have licences.
	content = slices.Clone(content)
	for i, f := range content {
		if rest, ok := strings.CutPrefix(f.Path, "LICENCES/"); ok {
			switch {
			case k.nfpm != "deb":
				content[i].Path = "/usr/share/licenses/" + name + "/" + rest
			case rest == "LICENSE":
				content[i].Path = "/usr/share/doc/" + name + "/copyright"
			default:
				content[i].Path = "/usr/share/doc/" + name + "/" + rest
			}
		}
	}
	if k.nfpm == "rpm" {
		content = slices.Concat(folders("/usr/share/licenses/"+name, content, at), content)
	}
	config["contents"] = content
	return json.MarshalIndent(config, "", "\t")
}

// folders gives the folder top and those in it that the files need. An .rpm has to say that
// they are its own, or they stay when it is removed.
func folders(top string, content []file, at time.Time) (all []file) {
	seen := map[string]bool{}
	for _, f := range content {
		for dir := filepath.Dir(f.Path); (dir == top || strings.HasPrefix(dir, top+"/")) && !seen[dir]; dir = filepath.Dir(dir) {
			seen[dir] = true
			d := entry(dir, "", 0o755, at)
			d.Type = "dir"
			all = append(all, d)
		}
	}
	slices.SortFunc(all, func(a, b file) int { return strings.Compare(a.Path, b.Path) })
	return all
}

func entry(path, source string, mode int, at time.Time) file {
	f := file{Path: path, Source: source}
	f.Info.Mode, f.Info.MTime = mode, at.Format(time.RFC3339)
	return f
}

// put writes a file that comes into a package.
func put(root, name, path string, data []byte, mode int, at time.Time) (file, error) {
	source := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(source), 0o755); err != nil {
		return file{}, err
	}
	return entry(path, source, mode, at), os.WriteFile(source, data, 0o644)
}

// stageCommand takes the command and its licences out of the archive of the release.
func stageCommand(root, version, arch string, at time.Time, dir string) (files []file, err error) {
	data, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%s_%s_linux_%s.tar.gz", command, version, arch)))
	if err != nil {
		return nil, err
	}
	z, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if err == io.EOF {
			return files, nil
		} else if err != nil {
			return nil, err
		}
		_, name, ok := strings.Cut(h.Name, "/")
		if !ok || h.Typeflag != tar.TypeReg || !filepath.IsLocal(name) {
			return nil, fmt.Errorf("the release has %q in it", h.Name)
		}
		data, err := io.ReadAll(r)
		if err != nil {
			return nil, err
		}
		path, mode := "LICENCES/"+name, 0o644
		switch name {
		case "ospacefs":
			path, mode = "/usr/bin/ospacefs", 0o755
		case "README.md":
			continue
		}
		f, err := put(root, name, path, data, mode, at)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
	}
}

// stageApp builds the app, and finds the licences of all modules in it.
func stageApp(root, version, arch string, at time.Time) (files []file, err error) {
	const module = "desktop"
	env := []string{"GOOS=linux", "GOARCH=" + arch, "CGO_ENABLED=0", "GOFLAGS=-mod=readonly", "GOWORK=off", "GOAMD64=v1", "GOARM64=v8.0", "GOEXPERIMENT=", "GOFIPS140=off"}
	exe := filepath.Join(root, "ospacefs-desktop")
	if err := run(module, env, "go", "build", "-trimpath", "-buildvcs=false", "-tags", appTags, "-ldflags", "-s -w -X main.version="+version, "-o", exe, "."); err != nil {
		return nil, err
	}
	files = append(files, entry("/usr/bin/ospacefs-desktop", exe, 0o755, at))
	icon, err := filepath.Abs(filepath.Join(module, "internal/ui/page/icon.svg"))
	if err != nil {
		return nil, err
	}
	files = append(files, entry("/usr/share/icons/hicolor/scalable/apps/"+appID+".svg", icon, 0o644, at))
	err = licences(module, env, func(name string, data []byte) error {
		// What the command has too comes from there.
		f, err := put(root, "app-licenses/"+name, "LICENCES/app-licenses/"+name, data, 0o644, at)
		files = append(files, f)
		return err
	})
	return files, err
}

var licenceName = regexp.MustCompile(`(?i)^(licen[cs]e|copying|notice|patents|copyright|authors)`)

// licences gives those of all modules in the app.
func licences(module string, env []string, file func(path string, data []byte) error) error {
	cmd := exec.Command("go", "list", "-deps", "-tags", appTags, "-json=Module", ".")
	cmd.Dir, cmd.Env, cmd.Stderr = module, append(os.Environ(), env...), os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for in := json.NewDecoder(bytes.NewReader(out)); ; {
		var p struct {
			Module *struct {
				Path, Dir string
				Main      bool
			}
		}
		if err := in.Decode(&p); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		if p.Module == nil || p.Module.Main || seen[p.Module.Path] {
			continue
		}
		seen[p.Module.Path] = true
		entries, err := os.ReadDir(p.Module.Dir)
		if err != nil {
			return err
		}
		found := false
		for _, e := range entries {
			if e.IsDir() || !licenceName.MatchString(e.Name()) || strings.HasSuffix(e.Name(), ".go") {
				continue
			}
			data, err := os.ReadFile(filepath.Join(p.Module.Dir, e.Name()))
			if err != nil {
				return err
			}
			if err := file(p.Module.Path+"/"+e.Name(), data); err != nil {
				return err
			}
			found = true
		}
		if !found {
			return fmt.Errorf("there is no licence in %s", p.Module.Path)
		}
	}
}

func run(dir string, env []string, args ...string) error {
	cmd := exec.Command(args[0], args[1:]...)
	var said bytes.Buffer
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, append(os.Environ(), env...), &said, &said
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w\n%s", strings.Join(args[:3], " "), err, said.String())
	}
	return nil
}
