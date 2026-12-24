package nsdb

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// Entry is what a file system needs to know about an inode without its content.
type Entry struct {
	Ino    uint64
	Parent uint64 // 0 for the top folder
	Name   string
	Type   metalog.FileType
	Mode   uint32
	Mtime  int64  // Unix nanoseconds
	Size   int64  // of the file or the symlink target, 0 for a folder
	Ver    uint64 // files only
}

// Lookup returns the entry called name in the folder dir. It returns
// ErrNotExist also if dir does not exist or is not a folder.
func (d *DB) Lookup(ctx context.Context, dir uint64, name string) (Entry, error) {
	return d.get(ctx, func(v *view) (*row, error) { return v.named(dir, name) })
}

// Stat returns the entry of an inode.
func (d *DB) Stat(ctx context.Context, ino uint64) (Entry, error) {
	return d.get(ctx, func(v *view) (*row, error) { return v.entry(ino) })
}

// get runs find, whose first statement decides unless it finds nothing. Only
// then is a snapshot needed, to see why.
func (d *DB) get(ctx context.Context, find func(*view) (*row, error)) (Entry, error) {
	complete := false
	var r *row
	err := d.point(ctx, func(v *view) (err error) {
		v.partial = &complete
		r, err = find(v)
		return err
	})
	if err == nil && r == nil {
		err = d.read(ctx, func(v *view) (err error) {
			r, err = find(v)
			return err
		})
	}
	if err != nil {
		return Entry{}, err
	}
	if r == nil {
		return Entry{}, ErrNotExist
	}
	return r.Entry, nil
}

// Inode returns an inode with its content or symlink target.
func (d *DB) Inode(ctx context.Context, ino uint64) (*metalog.Inode, error) {
	var n *metalog.Inode
	err := d.read(ctx, func(v *view) (err error) {
		n, err = v.Inode(ino)
		return err
	})
	if err == nil && n == nil {
		err = ErrNotExist
	}
	return n, err
}

// ReadDir returns up to limit entries of the folder dir whose names sort after
// the given one, in the order of the bytes of their names. Start with "" and go
// on with the last name; a result shorter than limit is the end.
//
// Each page is one snapshot, and segments may be applied in between. As the
// cursor is a name, an entry that stays in the folder under its name is returned
// exactly once, whatever happens to the others, also if the entry the cursor
// names is gone.
func (d *DB) ReadDir(ctx context.Context, dir uint64, after string, limit int) ([]Entry, error) {
	if limit < 1 {
		return nil, fmt.Errorf("nsdb: list %d entries", limit)
	}
	var out []Entry
	err := d.read(ctx, func(v *view) error {
		r, err := v.entry(dir)
		if err != nil {
			return err
		}
		if r == nil {
			return ErrNotExist
		}
		if r.Type != metalog.TypeDir {
			return ErrNotDir
		}
		if err := v.unknown(dir); err != nil {
			return err
		}
		out = make([]Entry, 0, min(limit, 1024))
		return v.each(sList, 3, func(c []driver.Value) error {
			name, _ := c[0].([]byte)
			ino, err := num(c[1])
			if err != nil {
				return err
			}
			e, err := decodeRow(dir, name, ino, c[2])
			if err != nil {
				return err
			}
			out = append(out, e.Entry)
			return nil
		}, int64(dir), []byte(after), int64(limit))
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Resolve returns the entry at a path from the top folder, all of it in one
// snapshot. Empty parts are ignored, "." and ".." have no meaning, and symlinks
// are not followed.
func (d *DB) Resolve(ctx context.Context, path string) (Entry, error) {
	var at *row
	err := d.read(ctx, func(v *view) (err error) {
		if at, err = v.entry(metalog.RootIno); err != nil {
			return err
		}
		for name := range strings.SplitSeq(path, "/") {
			switch {
			case at == nil:
				return ErrNotExist
			case name == "":
				continue
			case at.Type != metalog.TypeDir:
				return ErrNotDir
			}
			if at, err = v.named(at.Ino, name); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && at == nil {
		err = ErrNotExist
	}
	if err != nil {
		return Entry{}, err
	}
	return at.Entry, nil
}

// Position returns how much of the log the database holds.
func (d *DB) Position(ctx context.Context) (p metalog.Position, err error) {
	err = d.point(ctx, func(v *view) (err error) {
		p, err = v.Position()
		return err
	})
	return p, err
}
