package nsdb

import (
	"context"
	"database/sql/driver"
	"math"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Check reads the whole database and compares everything in it that is stored
// twice. It returns ErrDamaged if something does not fit, and condemns the
// database, as any call does that finds damage. This also finds rows that lookups
// miss, which no single read can. It takes seconds for a million files and holds
// a View all that time. A DB runs it by itself: soon after it was not closed
// properly, and once a week.
func (d *DB) Check(ctx context.Context) error {
	return d.read(ctx, func(v *view) error {
		res, err := v.texts(ctx, "PRAGMA integrity_check(5)")
		if err != nil {
			return err
		}
		if len(res) != 1 || res[0] != "ok" {
			return damaged("%s", strings.Join(res, "; "))
		}
		v.confirm = false // all rows are read anyway
		if _, _, err := v.reindex(); err != nil {
			return err
		}
		if _, err := v.metaPosition(metaSuspect); err != nil {
			return err
		}
		for _, k := range []uint64{metaBase, metaChecked} {
			if _, err := v.metaNumber(k); err != nil {
				return err
			}
		}
		if err := v.checkPartial(); err != nil {
			return err
		}
		if err := v.checkEntries(); err != nil {
			return err
		}
		if err := v.each(sChunkScan, 2, func(r []driver.Value) error {
			key, err := num(r[0])
			if err != nil {
				return err
			}
			c, err := decodeChunk(int64(key), r[1])
			if err != nil {
				return err
			}
			p, err := v.packByN(c.n)
			if err == nil && p != nil {
				_, err = c.valid(p.ID)
			}
			return err
		}, int64(-1), int64(math.MaxInt64)); err != nil {
			return err
		}
		if err := v.each(sAllRemaps, 2, func(r []driver.Value) error {
			from, _ := r[0].([]byte)
			h, _ := r[1].([]byte)
			if len(from) != len(pack.ID{}) || len(h) != len(pack.Hash{}) {
				return damaged("key of a remap")
			}
			_, err := v.Remap(pack.ID(from), pack.Hash(h))
			return err
		}); err != nil {
			return err
		}
		// Reading a row the normal way checks it.
		for _, c := range []struct {
			id   stmtID
			cols int
			look func([]driver.Value) error
		}{
			{sAllCopies, 2, v.checkCopyRow}, {sAllDirs, 1, v.checkDir}, {sAllPacks, 1, v.checkPack},
			{sAllAliases, 1, v.checkAlias}, {sAllStreams, 1, v.checkStream},
		} {
			if err := v.each(c.id, c.cols, c.look); err != nil {
				return err
			}
		}
		return v.checkTxns()
	})
}

func (v *view) checkEntries() error {
	partial, err := v.isPartial()
	if err != nil {
		return err
	}
	dirs := map[uint64]bool{0: true}
	var ext, unknown int64
	err = v.each(sWalk, 4, func(c []driver.Value) error {
		r, err := scanRow(c)
		if err != nil {
			return err
		}
		if !dirs[r.Parent] {
			p, err := v.entry(r.Parent)
			if err != nil {
				return err
			}
			if p == nil || !p.known() { // it may be one that is not loaded
				state, _, err := v.dir(r.Parent)
				if err != nil {
					return err
				}
				if !partial || state == dirRemoved || state == dirLoaded {
					return damaged("the parent %d of inode %d does not exist", r.Parent, r.Ino)
				}
			} else if p.Type != metalog.TypeDir {
				return damaged("the parent %d of inode %d is not a directory", r.Parent, r.Ino)
			}
			dirs[r.Parent] = true
		}
		if r.ext {
			ext++
		}
		switch r.Type {
		case 0:
			unknown++
			_, err = v.patch(r)
		case metalog.TypeFile:
			_, err = v.content(r)
		case metalog.TypeSymlink:
			_, err = v.data(r)
		case metalog.TypeDir:
			var state uint64
			if state, _, err = v.dir(r.Ino); err == nil && state != dirLoaded && state != dirUnloaded {
				err = damaged("directory %d is not in the list of them", r.Ino)
			}
		}
		if err != nil || r.origin == 0 {
			return err
		}
		if ino, err := v.copyOf(r.origin, r.Ver); err != nil {
			return err
		} else if ino != r.Ino {
			return damaged("inode %d is not found as a copy of %d", r.Ino, r.origin)
		}
		return nil
	}, int64(-1), []byte{0})
	if err != nil {
		return err
	}
	r, err := v.row(sTotals, 2)
	if err != nil {
		return err
	}
	contents, err := num(r[0])
	if err != nil {
		return err
	}
	patches, err := num(r[1])
	if err != nil {
		return err
	}
	if int64(contents) != ext || int64(patches) != unknown {
		return damaged("%d contents for %d files, changes to %d inodes for %d", contents, ext, patches, unknown)
	}
	return nil
}

// checkCopyRow also checks that the inode agrees.
func (v *view) checkCopyRow(r []driver.Value) error {
	if err := v.checkCopy(r); err != nil {
		return err
	}
	origin, ver := uint64(r[0].(int64)), uint64(r[1].(int64))
	ino, err := v.copyOf(origin, ver)
	if err != nil {
		return err
	}
	e, err := v.entry(ino)
	if err != nil {
		return err
	}
	if e != nil && e.known() {
		if e.origin != origin || e.Ver != ver {
			return damaged("inode %d is not a copy of %d", ino, origin)
		}
		return nil
	}
	partial, err := v.isPartial()
	if err != nil {
		return err
	}
	state, _, err := v.dir(ino)
	if err == nil && (!partial || state == dirRemoved) {
		err = damaged("inode %d, a copy of %d, does not exist", ino, origin)
	}
	return err
}

func (v *view) checkDir(r []driver.Value) error {
	ino, err := num(r[0])
	if err != nil {
		return err
	}
	state, _, err := v.dir(ino)
	if err != nil {
		return err
	}
	e, err := v.entry(ino)
	if err != nil {
		return err
	}
	partial, err := v.isPartial()
	if err != nil {
		return err
	}
	isDir := e != nil && e.Type == metalog.TypeDir
	unknown := partial && (e == nil || !e.known())
	if state == dirRemoved && isDir || state == dirLoaded && !isDir || state == dirUnloaded && !isDir && !unknown {
		return damaged("directory %d has state %d", ino, state)
	}
	return nil
}

func (v *view) checkTxns() error {
	var before *run
	var stream []byte
	return v.each(sAllTxns, 5, func(r []driver.Value) error {
		x, err := decodeStreamRun(r)
		if err != nil {
			return err
		}
		id := r[0].([]byte)
		if string(id) == string(stream) && before.last >= x.first {
			return damaged("transaction %d of stream %x is in two segments", x.first, id)
		}
		before, stream = x, id
		return nil
	})
}

func (v *view) checkPartial() error {
	partial, err := v.isPartial()
	if err != nil {
		return err
	}
	r, err := v.row(sUnloaded, 1)
	if err == nil && partial != (r != nil) {
		err = damaged("something is not loaded: %v, but meta says %v", r != nil, partial)
	}
	return err
}
