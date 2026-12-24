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
// a View all that time, so run it now and then when little else happens.
func (d *DB) Check(ctx context.Context) error {
	return d.read(ctx, func(v *view) error {
		res, err := v.texts(ctx, "PRAGMA integrity_check(5)")
		if err != nil {
			return err
		}
		if len(res) != 1 || res[0] != "ok" {
			return damaged("%s", strings.Join(res, "; "))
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
		// Reading a row the normal way checks it.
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
		if err := v.each(sAllAliases, 1, func(r []driver.Value) error {
			ino, err := num(r[0])
			if err == nil {
				_, err = v.Alias(ino)
			}
			return err
		}); err != nil {
			return err
		}
		return v.each(sAllTxns, 2, func(r []driver.Value) error {
			id, _ := r[0].([]byte)
			if len(id) != len(metalog.ID{}) {
				return damaged("transaction without a stream")
			}
			n, err := num(r[1])
			if err != nil {
				return err
			}
			_, err = v.TxnSeq(metalog.TxnID{Stream: metalog.ID(id), N: n})
			return err
		})
	})
}

func (v *view) checkEntries() error {
	dirs := map[uint64]bool{0: true}
	var ext, copies int64
	err := v.each(sWalk, 4, func(c []driver.Value) error {
		r, err := scanRow(c)
		if err != nil {
			return err
		}
		if !dirs[r.Parent] {
			p, err := v.entry(r.Parent)
			if err != nil {
				return err
			}
			if p == nil || p.Type != metalog.TypeDir {
				return damaged("the parent %d of inode %d is not a directory", r.Parent, r.Ino)
			}
			dirs[r.Parent] = true
		}
		if _, err := v.inode(r); err != nil {
			return err
		}
		if r.ext {
			ext++
		}
		if r.origin != 0 {
			copies++
			if ino, err := v.CopyOf(r.origin, r.Ver); err != nil {
				return err
			} else if ino != r.Ino {
				return damaged("inode %d is not found as a copy of %d", r.Ino, r.origin)
			}
		}
		if r.Type == metalog.TypeDir {
			if state, _, err := v.dir(r.Ino); err != nil {
				return err
			} else if state == dirRemoved {
				return damaged("directory %d is marked as removed", r.Ino)
			}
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
	stored, err := num(r[1])
	if err != nil {
		return err
	}
	if int64(contents) != ext || int64(stored) != copies {
		return damaged("%d contents for %d files, %d copies for %d", contents, ext, stored, copies)
	}
	return nil
}
