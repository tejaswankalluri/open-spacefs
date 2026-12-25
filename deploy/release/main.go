// Command release builds the files of a release: for each kind of computer an archive with
// the program and the licences of all that is in it, and their checksums. The same source
// and the same Go give the same bytes. "make release" runs it.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const program = "./cmd/ospacefs"

func main() {
	version := flag.String("version", "", "version, like v1.2.3")
	at := flag.Int64("time", 0, "time of all files in the archives, in seconds since 1970")
	out := flag.String("out", "dist", "folder for the files, which must be empty or not exist")
	flag.Parse()
	if err := release(*version, time.Unix(*at, 0).UTC(), *out); err != nil {
		fmt.Fprintln(os.Stderr, "release:", err)
		os.Exit(1)
	}
}

func release(version string, at time.Time, out string) error {
	if !regexp.MustCompile(`^[0-9A-Za-z][0-9A-Za-z.+-]*$`).MatchString(version) {
		return fmt.Errorf("%q cannot be a version", version)
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	if old, err := os.ReadDir(out); err != nil {
		return err
	} else if len(old) > 0 {
		return fmt.Errorf("the folder %s is not empty", out)
	}
	var sums strings.Builder
	for _, arch := range []string{"amd64", "arm64"} {
		name := fmt.Sprintf("open-spacefs_%s_linux_%s", version, arch)
		data, err := archive(name, version, arch, at)
		if err != nil {
			return fmt.Errorf("%s: %w", arch, err)
		}
		name += ".tar.gz"
		if err := os.WriteFile(filepath.Join(out, name), data, 0o644); err != nil {
			return err
		}
		line := fmt.Sprintf("%x  %s\n", sha256.Sum256(data), name)
		sums.WriteString(line)
		fmt.Print(line)
	}
	return os.WriteFile(filepath.Join(out, "checksums.txt"), []byte(sums.String()), 0o644)
}

// goCommand runs go for one kind of computer, without anything in the environment that
// could change the result.
func goCommand(arch string, args ...string) ([]byte, error) {
	cmd := exec.Command("go", args...)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0", "GOFLAGS=-mod=readonly",
		"GOAMD64=v1", "GOARM64=v8.0", "GOEXPERIMENT=", "GOFIPS140=off", "GOWORK=off")
	cmd.Stderr = os.Stderr
	return cmd.Output()
}

// archive returns the .tar.gz with one folder of the given name.
func archive(name, version, arch string, at time.Time) ([]byte, error) {
	tmp, err := os.MkdirTemp("", "release-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	exe := filepath.Join(tmp, "ospacefs")
	if _, err := goCommand(arch, "build", "-trimpath", "-buildvcs=false", "-ldflags", "-s -w -X main.version="+version, "-o", exe, program); err != nil {
		return nil, fmt.Errorf("go build: %w", err)
	}
	files, err := licences(exe, arch)
	if err != nil {
		return nil, err
	}
	for _, own := range []string{"LICENSE", "NOTICE", "README.md"} {
		files[own] = own
	}
	files["ospacefs"] = exe

	var buf bytes.Buffer
	z, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil, err
	}
	w := tar.NewWriter(z)
	for _, to := range slices.Sorted(maps.Keys(files)) {
		data, err := os.ReadFile(files[to])
		if err != nil {
			return nil, err
		}
		mode := int64(0o644)
		if to == "ospacefs" {
			mode = 0o755
		}
		h := &tar.Header{Typeflag: tar.TypeReg, Name: name + "/" + to, Mode: mode, Size: int64(len(data)), ModTime: at}
		if err := w.WriteHeader(h); err != nil {
			return nil, err
		}
		if _, err := w.Write(data); err != nil {
			return nil, err
		}
	}
	if err := errors.Join(w.Close(), z.Close()); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// goPackage is what go list says of a package.
type goPackage struct {
	Dir      string
	Standard bool
	Module   *struct {
		Path, Dir string
		Main      bool
	}
}

// licences finds the licence of each module in the program, and that of Go, which is in it
// too. It returns the files by their names in the archive.
func licences(exe, arch string) (map[string]string, error) {
	out, err := goCommand(arch, "list", "-deps", "-json=Dir,Standard,Module", program)
	if err != nil {
		return nil, fmt.Errorf("go list: %w", err)
	}
	files, seen := map[string]string{}, map[string]bool{}
	for in := json.NewDecoder(bytes.NewReader(out)); ; {
		var p goPackage
		if err := in.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		if p.Standard || p.Module == nil || p.Module.Main {
			continue
		}
		seen[p.Module.Path] = true
		if err := collect(files, "licenses/"+p.Module.Path, p.Module.Dir, p.Dir); err != nil {
			return nil, err
		}
	}
	// What the program itself says is in it.
	info, err := buildinfo.ReadFile(exe)
	if err != nil {
		return nil, err
	}
	for _, m := range info.Deps {
		if !seen[m.Path] {
			return nil, fmt.Errorf("nobody has looked for the licence of %s", m.Path)
		}
	}
	root, err := goCommand(arch, "env", "GOROOT")
	if err != nil {
		return nil, err
	}
	dir := strings.TrimSpace(string(root))
	return files, collect(files, "licenses/go", dir, dir)
}

var (
	licenceName = regexp.MustCompile(`(?i)^(un)?(licen[cs]e|copying)`)
	alsoName    = regexp.MustCompile(`(?i)^(notice|patents|copyright|authors)`)
	codeName    = regexp.MustCompile(`(?i)\.(go|s|c|h)$`)
)

// collect adds what the module in the folder top says of its licence, there and in the
// folders down to that of the package: some have code of others with a licence of its own.
func collect(files map[string]string, to, top, dir string) error {
	found := false
	for d := dir; ; d = filepath.Dir(d) {
		sub, err := filepath.Rel(top, d)
		if err != nil || strings.HasPrefix(sub, "..") {
			return fmt.Errorf("%s is not in %s", dir, top)
		}
		entries, err := os.ReadDir(d)
		if err != nil {
			return err
		}
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() || codeName.MatchString(name) || !licenceName.MatchString(name) && !alsoName.MatchString(name) {
				continue
			}
			files[filepath.ToSlash(filepath.Join(to, sub, name))] = filepath.Join(d, name)
			found = found || d == top && licenceName.MatchString(name)
		}
		if d == top {
			break
		}
	}
	if !found {
		return fmt.Errorf("there is no licence in %s", top)
	}
	return nil
}
