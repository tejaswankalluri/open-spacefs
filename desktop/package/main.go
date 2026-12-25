// Command package builds the .deb of the app for Ubuntu and Debian. It has the program
// ospacefs too, exactly as it is in the archive of the release. Nothing here needs root:
//
//	go run ./package -version v1.2.3 -time SECONDS -out FOLDER
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	name = "open-spacefs-desktop"
	id   = "io.github.tejaswankalluri.OpenSpaceFS"
	tags = "purego,production"
)

var (
	//go:embed ospacefs-desktop.apparmor
	profile []byte
	//go:embed postinst
	postinst []byte
	//go:embed io.github.tejaswankalluri.OpenSpaceFS.desktop
	entry []byte
)

func main() {
	version := flag.String("version", "", "version, like v1.2.3")
	at := flag.Int64("time", 0, "time of all files, in seconds since 1970")
	out := flag.String("out", "dist", "folder for the package")
	arch := flag.String("arch", "amd64", "amd64 or arm64")
	dist := flag.String("release", "", "folder with the files that make release has built. Without it they are built first")
	flag.Parse()
	file, err := build(*version, *arch, time.Unix(*at, 0).UTC(), *dist, *out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "package:", err)
		os.Exit(1)
	}
	fmt.Println(file)
}

var afterTag = regexp.MustCompile(`(-[0-9]+-g[0-9a-f]+)?(-dirty)?$`)

// debVersion makes the version of a package out of what git describe says: v0.1.0-5-gabc
// comes after 0.1.0 and before 0.1.1, and v1.0.0-rc1 before 1.0.0.
func debVersion(v string) (string, error) {
	i := afterTag.FindStringIndex(v)[0]
	d := strings.ReplaceAll(strings.TrimPrefix(v[:i], "v"), "-", "~") + strings.ReplaceAll(v[i:], "-", "+")
	if !regexp.MustCompile(`^[0-9][0-9A-Za-z.+~]*$`).MatchString(d) {
		return "", fmt.Errorf("%q cannot be the version of a package", v)
	}
	return d, nil
}

func build(version, arch string, at time.Time, dist, out string) (string, error) {
	deb, err := debVersion(version)
	if err != nil {
		return "", err
	}
	tmp, err := os.MkdirTemp("", "deb-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	root := filepath.Join(tmp, "root")
	put := func(path string, data []byte, mode fs.FileMode) error {
		path = filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, data, mode)
	}

	// The CLI and its licences, out of the release.
	if dist == "" {
		dist = filepath.Join(tmp, "dist")
		if err := run("..", nil, "go", "run", "./deploy/release", "-version", version, "-time", fmt.Sprint(at.Unix()), "-out", dist); err != nil {
			return "", err
		}
	}
	doc := "usr/share/doc/" + name + "/"
	cli, err := os.ReadFile(filepath.Join(dist, fmt.Sprintf("open-spacefs_%s_linux_%s.tar.gz", version, arch)))
	if err != nil {
		return "", err
	}
	if err := unpack(cli, func(path string, data []byte) error {
		switch path {
		case "ospacefs":
			return put("usr/bin/ospacefs", data, 0o755)
		case "README.md":
			return nil
		case "LICENSE":
			return put(doc+"copyright", data, 0o644)
		}
		return put(doc+path, data, 0o644)
	}); err != nil {
		return "", err
	}

	env := []string{"GOOS=linux", "GOARCH=" + arch, "CGO_ENABLED=0", "GOFLAGS=-mod=readonly", "GOWORK=off", "GOAMD64=v1", "GOARM64=v8.0"}
	app := filepath.Join(root, "usr/bin/ospacefs-desktop")
	if err := run(".", env, "go", "build", "-trimpath", "-buildvcs=false", "-tags", tags, "-ldflags", "-s -w", "-o", app, "."); err != nil {
		return "", err
	}
	if err := licences(env, func(path string, data []byte) error { return put(doc+"licenses/"+path, data, 0o644) }); err != nil {
		return "", err
	}
	icon, err := os.ReadFile("internal/ui/page/icon.svg")
	if err != nil {
		return "", err
	}
	for path, data := range map[string][]byte{
		"usr/share/applications/" + id + ".desktop":            entry,
		"usr/share/icons/hicolor/scalable/apps/" + id + ".svg": icon,
		"etc/apparmor.d/ospacefs-desktop":                      profile,
		"DEBIAN/conffiles":                                     []byte("/etc/apparmor.d/ospacefs-desktop\n"),
	} {
		if err := put(path, data, 0o644); err != nil {
			return "", err
		}
	}
	if err := put("DEBIAN/postinst", postinst, 0o755); err != nil {
		return "", err
	}
	size, err := finish(root, at)
	if err != nil {
		return "", err
	}
	control := fmt.Sprintf(`Package: %s
Version: %s
Architecture: %s
Maintainer: The Open-SpaceFS Authors <tejaswankalluri@users.noreply.github.com>
Installed-Size: %d
Depends: libc6, libgtk-4-1, libwebkitgtk-6.0-4, bubblewrap, fuse3, xdg-utils
Recommends: zenity
Section: utils
Priority: optional
Homepage: https://github.com/tejaswankalluri/open-spacefs
Description: folders whose files are kept in your own bucket
 The app of Open-SpaceFS: it connects a bucket of Cloudflare R2, or of another
 service that works like Amazon S3, and mounts its spaces as folders. The
 command ospacefs for the terminal is in this package too.
`, name, deb, arch, size/1024+1)
	if err := put("DEBIAN/control", []byte(control), 0o644); err != nil {
		return "", err
	}
	if _, err := finish(root, at); err != nil {
		return "", err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return "", err
	}
	file := filepath.Join(out, fmt.Sprintf("%s_%s_%s.deb", name, deb, arch))
	return file, run(".", []string{fmt.Sprint("SOURCE_DATE_EPOCH=", at.Unix())}, "dpkg-deb", "--root-owner-group", "-Zxz", "--build", root, file)
}

func run(dir string, env []string, args ...string) error {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = dir, append(os.Environ(), env...), os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w", strings.Join(args[:2], " "), err)
	}
	return nil
}

// unpack gives each file of a .tar.gz of a release, without the folder that all are in.
func unpack(data []byte, file func(path string, data []byte) error) error {
	z, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return err
	}
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		_, path, ok := strings.Cut(h.Name, "/")
		if !ok || h.Typeflag != tar.TypeReg || !filepath.IsLocal(path) {
			return fmt.Errorf("the release has %q in it", h.Name)
		}
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if err := file(path, data); err != nil {
			return err
		}
	}
}

var licenceName = regexp.MustCompile(`(?i)^(licen[cs]e|copying|notice|patents|copyright|authors)`)

// licences gives those of all modules in the app.
func licences(env []string, file func(path string, data []byte) error) error {
	cmd := exec.Command("go", "list", "-deps", "-tags", tags, "-json=Module", ".")
	cmd.Env, cmd.Stderr = append(os.Environ(), env...), os.Stderr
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

// finish gives everything the same time and the usual modes, whatever the umask is. It
// returns the size of the files.
func finish(root string, at time.Time) (size int64, err error) {
	var dirs []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		mode := fs.FileMode(0o644)
		if d.IsDir() || st.Mode()&0o100 != 0 {
			mode = 0o755
		}
		if err := os.Chmod(path, mode); err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, path)
			return nil
		}
		size += st.Size()
		return os.Chtimes(path, at, at)
	})
	for _, dir := range dirs {
		if err == nil {
			err = os.Chtimes(dir, at, at)
		}
	}
	return size, err
}
