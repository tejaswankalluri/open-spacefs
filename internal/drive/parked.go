package drive

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// parkedIn lists what e keeps and cannot upload, by path.
func (d *Drive) parkedIn(ctx context.Context, e *engine) []Parked {
	var all []Parked
	for _, k := range e.ing.Kept() {
		p := Parked{Kept: k}
		if k.Name != "" {
			p.Path = e.path(d.numbered(ctx, e), metalog.Place{Parent: k.Parent, Name: k.Name})
		}
		all = append(all, p)
	}
	slices.SortStableFunc(all, func(a, b Parked) int { return cmp.Compare(a.Path, b.Path) })
	return all
}

// Parked lists what is kept on this computer and cannot be uploaded, by path. Status has
// the same list, but not more than 1000 of them.
func (d *Drive) Parked(ctx context.Context) (all []Parked, err error) {
	err = d.do(ctx, func(ctx context.Context, e *engine) error {
		all = d.parkedIn(ctx, e)
		return nil
	})
	return all, err
}

// SavedParked says what SaveParked has written.
type SavedParked struct {
	ingest.Saved
	File string // the path of the new file
	// List is the path of a text file that names what is missing. It is empty if nothing
	// is.
	List string
}

// SaveParked writes the file as it is with a kept change into folder, which has to exist
// and should not be in a mounted drive. It makes a new file, with the name of the file, or
// with a number added to that: nothing that exists is written to. What cannot be read is
// zeros in the file, and is listed in a text file beside it. The change stays kept.
func (d *Drive) SaveParked(ctx context.Context, id, folder string) (out SavedParked, err error) {
	if i, err := os.Stat(folder); err != nil {
		return out, err
	} else if !i.IsDir() {
		return out, fmt.Errorf("%s: %w", folder, ingest.ErrNotDir)
	}
	err = d.do(ctx, func(ctx context.Context, e *engine) error {
		all := d.parkedIn(ctx, e)
		i := slices.IndexFunc(all, func(p Parked) bool { return p.ID == id })
		if i < 0 {
			return ingest.ErrNoSuchChange
		}
		out, err = save(ctx, e.ing, all[i], folder)
		return err
	})
	return out, err
}

func save(ctx context.Context, ing *ingest.Ingest, p Parked, folder string) (out SavedParked, err error) {
	name := p.Name
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		name = "unknown file " + p.ID
	}
	var made []*os.File
	defer func() {
		for _, f := range made {
			err = errors.Join(err, f.Close())
		}
		if err != nil { // only what was made here
			for _, f := range made {
				_ = os.Remove(f.Name())
			}
			out = SavedParked{}
		}
	}()
	f, err := createNew(folder, name)
	if err != nil {
		return out, err
	}
	made = append(made, f)
	if out.Saved, err = ing.Save(ctx, p.ID, f); err != nil {
		return out, err
	}
	if err := errors.Join(f.Truncate(out.Size), f.Sync()); err != nil {
		return out, err
	}
	out.File = f.Name()
	if len(out.Missing)+len(out.Notes) == 0 {
		return out, syncDir(folder)
	}
	l, err := createNew(folder, filepath.Base(out.File)+" missing.txt")
	if err != nil {
		return out, err
	}
	made = append(made, l)
	out.List = l.Name()
	if _, err := io.WriteString(l, missingText(p.Path, out)); err != nil {
		return out, err
	}
	return out, errors.Join(l.Sync(), syncDir(folder))
}

// syncDir makes new names in folder last, as the user may give the change up next.
func syncDir(folder string) error {
	d, err := os.Open(folder)
	if err != nil {
		return err
	}
	err = d.Sync()
	if errors.Is(err, errors.ErrUnsupported) || errors.Is(err, syscall.EINVAL) { // some file systems cannot
		err = nil
	}
	return errors.Join(err, d.Close())
}

func missingText(path string, s SavedParked) string {
	var b strings.Builder
	fmt.Fprintf(&b, "This is about %q, which was saved from %q.\n", filepath.Base(s.File), path)
	if len(s.Missing) > 0 {
		b.WriteString("\nThese parts could not be read. In the saved file they are zeros:\n")
		for _, m := range s.Missing {
			fmt.Fprintf(&b, "  %d bytes from byte %d on: %v\n", m.Len, m.Off, m.Err)
		}
	}
	if len(s.Notes) > 0 {
		b.WriteString("\nMore may be missing or old, and it is not known where:\n")
		for _, err := range s.Notes {
			fmt.Fprintf(&b, "  %v\n", err)
		}
	}
	return b.String()
}

// createNew makes a file that did not exist. If the name is taken it adds a number, and
// if it is too long with what is added, it is cut.
func createNew(folder, name string) (*os.File, error) {
	ext := filepath.Ext(name)
	if len(ext) == len(name) || len(ext) > 30 {
		ext = ""
	}
	base := strings.TrimSuffix(name, ext)
	for i := 1; ; i++ {
		end := ext
		if i > 1 {
			end = fmt.Sprintf(" (%d)%s", i, ext)
		}
		cut := min(len(base), 255-len(end))
		for cut < len(base) && cut > 0 && !utf8.RuneStart(base[cut]) {
			cut--
		}
		f, err := os.OpenFile(filepath.Join(folder, base[:cut]+end), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil || !errors.Is(err, os.ErrExist) || i > 1000 {
			return f, err
		}
	}
}

// DiscardParked gives up kept changes for good, see ingest.Discard: ids has to name all of
// them as Parked does now. Afterwards the files are as the log has them.
func (d *Drive) DiscardParked(ctx context.Context, ids ...string) error {
	defer kick(d.keep)
	began := false // an attempt that could not be stored
	return d.change(ctx, func(ctx context.Context, e *engine) error {
		d.names.Lock()
		defer d.names.Unlock()
		var inos []uint64
		var places []metalog.Place
		var made []uint64
		for _, k := range e.ing.Kept() {
			if !slices.Contains(ids, k.ID) {
				continue
			}
			inos = append(inos, k.Ino)
			if k.Name != "" {
				places = append(places, metalog.Place{Parent: k.Parent, Name: k.Name})
			}
			if k.New {
				made = append(made, k.Ino)
			}
		}
		end := d.begin(inos, places...)
		err := e.ing.Discard(ctx, ids...)
		end()
		if began && errors.Is(err, ingest.ErrNoSuchChange) {
			return nil // it was stored after all
		}
		if err != nil && !errors.Is(err, ingest.ErrNotStored) {
			return err
		}
		began = true
		c := d.around(inos...)
		for _, p := range places {
			c.place(p)
		}
		for _, ino := range made {
			d.removed(ino, d.known(ino))
		}
		d.changed(c)
		return err
	})
}
