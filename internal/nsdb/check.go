package nsdb

import (
	"context"
	"database/sql/driver"
	"math"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Check reads the whole database and compares everything in it that is stored
// twice. It returns ErrDamaged if something does not fit, and condemns the
// database, as any call does that finds damage. This also finds rows that lookups
// miss, which no single read can. It takes seconds for a million files and holds
// a View all that time. A DB runs it by itself, but slower: soon after it was not
// closed properly, and once a day.
//
// Only one runs at a time. If another one is running, Check waits for it, makes it
// hurry, and takes over its result, although that one does not see the latest changes.
// See LastCheck to find out whether one is due.
func (d *DB) Check(ctx context.Context) error {
	return d.awaitCheck(ctx, d.checked.Load())
}

func (d *DB) awaitCheck(ctx context.Context, ended int64) error {
	d.awaited.Add(1)
	defer d.awaited.Add(-1)
	return d.check(ctx, ended, nil)
}

// LastCheck tells when the last Check that has ended began, whoever started it, also
// before the database was opened. That one found nothing wrong up to that time:
// otherwise this returns ErrDamaged, as all calls do then, and the next Open starts
// from empty. The time is zero if a Check is due because the database was not closed
// properly. Making a new database counts as a Check. If the clock was wrong, the time
// is, too, and may be in the future.
func (d *DB) LastCheck(ctx context.Context) (at time.Time, err error) {
	err = d.read(ctx, func(v *view) error {
		n, err := v.metaNumber(metaChecked)
		if n != 0 && !d.due.Load() {
			at = time.Unix(int64(n), 0)
		}
		return err
	})
	return at, err
}

// anew as the argument of check means that the result of another one will not do.
const anew = -1

// check does nothing if another one has ended since checked was ended. That one may
// have begun before the caller asked, and does not see what was written since.
func (d *DB) check(ctx context.Context, ended int64, rest func()) error {
	select {
	case d.checking <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-d.checking }()
	if ended != anew && d.checked.Load() != ended {
		_, err := d.LastCheck(ctx) // damaged or closed by now?
		return err
	}
	at := time.Now()
	if err := d.checkAll(ctx, rest); err != nil {
		return err
	}
	d.checked.Add(1)
	d.due.Store(false)
	return d.setChecked(ctx, at)
}

func (d *DB) checkAll(ctx context.Context, rest func()) error {
	return d.read(ctx, func(v *view) error {
		v.rest = rest
		if err := v.integrity("5"); err != nil { // the most errors to report
			return err
		}
		if _, _, err := v.reindex(); err != nil {
			return err
		}
		for _, k := range []uint64{metaPosition, metaSuspect} {
			if _, err := v.metaPosition(k); err != nil {
				return err
			}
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
		if err := v.scan(sChunkScan, 2, func(r []driver.Value) error {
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
		// Reading a row the normal way checks it.
		for _, c := range []struct {
			id   stmtID
			cols int
			look func([]driver.Value) error
		}{
			{sAllRemaps, 2, v.checkRemap}, {sAllCopies, 2, v.checkCopy}, {sAllDirs, 4, v.checkDir}, {sAllPacks, 1, v.checkPack},
			{sAllAliases, 1, v.checkAlias}, {sAllStreams, 1, v.checkStream},
		} {
			if err := v.scan(c.id, c.cols, c.look); err != nil {
				return err
			}
		}
		return v.checkTxns()
	})
}

// integrity runs the check of SQLite: of a table, or with a number of everything.
func (v *view) integrity(what string) error {
	res, err := v.texts(v.ctx, "PRAGMA integrity_check("+what+")")
	if err != nil {
		return err
	}
	if len(res) != 1 || res[0] != "ok" {
		return damaged("%s", strings.Join(res, "; "))
	}
	return nil
}

// scan is each with rests.
func (v *view) scan(id stmtID, cols int, fn func(v []driver.Value) error, args ...driver.Value) error {
	n := 0
	return v.each(id, cols, func(r []driver.Value) error {
		if n++; n%64 == 0 {
			if v.rest != nil {
				v.rest()
			}
			if err := v.ctx.Err(); err != nil {
				return err
			}
		}
		return fn(r)
	}, args...)
}

func (v *view) checkEntries() error {
	partial, err := v.isPartial()
	if err != nil {
		return err
	}
	dirs := map[uint64]bool{0: true}
	var ext, unknown int64
	err = v.scan(sWalk, 4, func(c []driver.Value) error {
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
		if ino, err := v.CopyOf(r.origin, r.Ver); err != nil {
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

func (v *view) checkRemap(r []driver.Value) error {
	from, _ := r[0].([]byte)
	h, _ := r[1].([]byte)
	if len(from) != len(pack.ID{}) || len(h) != len(pack.Hash{}) {
		return damaged("key of a remap")
	}
	to, err := v.Remap(pack.ID(from), pack.Hash(h))
	if err == nil && to == nil {
		err = damaged("a remap from pack %s is not found", pack.ID(from))
	}
	return err
}

func (v *view) checkPack(r []driver.Value) error {
	b, _ := r[0].([]byte)
	if len(b) != len(pack.ID{}) {
		return damaged("a pack has an id of %d bytes", len(b))
	}
	p, err := v.packRow(pack.ID(b))
	if err == nil && p == nil {
		err = damaged("pack %s is in the index only", pack.ID(b))
	}
	return err
}

func (v *view) checkAlias(r []driver.Value) error {
	ino, err := num(r[0])
	if err != nil {
		return err
	}
	to, err := v.Alias(ino)
	if err == nil && to == 0 {
		err = damaged("alias of %d has no target", ino)
	}
	return err
}

func (v *view) checkStream(r []driver.Value) error {
	b, _ := r[0].([]byte)
	if len(b) != len(metalog.ID{}) {
		return damaged("a stream has an id of %d bytes", len(b))
	}
	s, err := v.stream(metalog.ID(b))
	if err == nil && s == nil {
		err = damaged("stream %s is in the index only", metalog.ID(b))
	}
	return err
}

// checkCopy also checks that the inode agrees.
func (v *view) checkCopy(r []driver.Value) error {
	origin, err := num(r[0])
	if err != nil {
		return err
	}
	ver, err := num(r[1])
	if err != nil {
		return err
	}
	ino, err := v.CopyOf(origin, ver)
	if err != nil {
		return err
	}
	if ino == 0 {
		return damaged("copy of %d has no inode", origin)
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
	state, _, err := dirRow(ino, r[1:])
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
	return v.scan(sAllTxns, 5, func(r []driver.Value) error {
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
