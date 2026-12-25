package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// RecoverStats reports what one mount-time sweep found and did (logged by the
// daemon, asserted by tests).
type RecoverStats struct {
	JournalEntries    int
	InterruptedWrites int    // files with stage_block but no later manifest_commit
	StagingFilesKept  int    // moved to UnsavedDir
	KeptIn            string // the folder with them
	OrphansDeleted    int
	GhostRowsRemoved  int // meta rows whose manifest does not exist in storage
}

// RecoverOpts tunes a sweep; zero values are production defaults.
type RecoverOpts struct {
	MaxOrphanDeletes int64            // bound deletions per sweep (default 1000)
	MinAge           time.Duration    // of an orphan; 0 means BlockAge, and less than 0 any (tests)
	OrphanTime       time.Duration    // for the whole orphan scan (default 10 s)
	Now              func() time.Time // injectable clock (tests)
	Log              *slog.Logger     // nil → slog.Default()
}

// Recover runs architecture §5.3 on mount for one space:
//
//  0. What the last daemon has left in stagingDir/spaces/<space> may be changes that
//     nobody else has. It is moved to UnsavedDir, before anything needs the network
//     or forgets the names. If the error is ErrStaged, there must be no mount, since
//     a new daemon would get in their way.
//  1. Journal replay/clean: entries whose write completed are dropped; files
//     with staged blocks but no newer manifest_commit count as interrupted —
//     nothing to redo (block PUTs are idempotent, manifest commits atomic),
//     only evidence to discard.
//  2. Throttled orphan scan: block objects not referenced by any current
//     manifest are deleted up to MaxOrphanDeletes, if they are old enough that no
//     machine can be about to store a manifest with them, see BlockAge. The mount
//     waits for this, so it ends after OrphanTime. Leftovers wait for the next mount.
func Recover(ctx context.Context, b store.Backend, db *meta.DB,
	space, stagingDir string, opts RecoverOpts,
) (*RecoverStats, error) {
	if opts.MaxOrphanDeletes <= 0 {
		opts.MaxOrphanDeletes = 1000
	}
	if opts.MinAge == 0 {
		opts.MinAge = BlockAge
	}
	if opts.OrphanTime <= 0 {
		opts.OrphanTime = 10 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	stats := &RecoverStats{}

	kept, dir, err := keepStaged(db, stagingDir, space)
	stats.StagingFilesKept, stats.KeptIn = kept, dir
	if err != nil {
		return stats, err
	}
	if kept > 0 {
		log.Error("pipeline: the last daemon did not end properly; what it had not uploaded was kept, with parts missing",
			"space", space, "files", kept, "in", dir)
	}

	stored, err := storageIndex(ctx, b, space, nil)
	if err != nil {
		return stats, err
	}
	// Meta rows whose manifest is absent from storage are ghosts of writes
	// that never committed: LoadSpace would otherwise resurrect them as files
	// pointing at nonexistent manifests. Storage is the source of truth.
	ghosts, gerr := reconcileRows(db, space, stored.files)
	if gerr != nil {
		return stats, gerr
	}
	stats.GhostRowsRemoved = ghosts
	if err := replayJournal(db, space, &stats.JournalEntries, &stats.InterruptedWrites); err != nil {
		return stats, err
	}

	orphans, err := deleteOrphans(ctx, b, space, stored, opts)
	if err != nil {
		return stats, err
	}
	stats.OrphansDeleted = orphans

	log.Info("pipeline: recovery sweep complete",
		"space", space,
		"journal_entries", stats.JournalEntries,
		"interrupted_writes", stats.InterruptedWrites,
		"ghost_rows_removed", stats.GhostRowsRemoved,
		"staging_files_kept", stats.StagingFilesKept,
		"orphans_deleted", stats.OrphansDeleted,
	)
	return stats, nil
}

// replayJournal classifies each file's entries and clears them all: completed
// writes need no further action, interrupted ones have lost their spill files
// (moved in step 0) and leave idempotent block PUTs for the orphan scan.
func replayJournal(db *meta.DB, space string, entries, interrupted *int) error {
	list, err := db.JournalList(space)
	if err != nil {
		return fmt.Errorf("pipeline: journal list: %w", err)
	}
	*entries = len(list)

	type perFile struct {
		lastStage   time.Time
		lastCommit  time.Time
		ids         []int64
		sawAnyStage bool
	}
	files := map[string]*perFile{}
	for _, e := range list {
		f := files[e.FileUUID]
		if f == nil {
			f = &perFile{}
			files[e.FileUUID] = f
		}
		f.ids = append(f.ids, e.ID)
		switch e.Op {
		case OpStageBlock:
			f.lastStage = time.Unix(e.CreatedAt, 0)
			f.sawAnyStage = true
		case OpManifestCommitted:
			// Payload shape is advisory; op presence is what matters.
			f.lastCommit = time.Unix(e.CreatedAt, 0)
		}
	}
	for uuid, f := range files {
		if f.sawAnyStage && f.lastCommit.Before(f.lastStage) {
			*interrupted++
			slog.Info("pipeline: recovery discarding interrupted write",
				"space", space, "uuid", uuid)
		}
		if err := db.JournalClear(space, uuid); err != nil {
			return fmt.Errorf("pipeline: journal clear %s: %w", uuid, err)
		}
	}
	return nil
}

// index is what the manifests of a space say.
type index struct {
	files  map[string]bool   // UUIDs
	blocks map[string]bool   // content keys
	etags  map[string]string // of the manifests, by object key
	// at is when the listing began, by the server's clock, or zero if it did not say.
	at time.Time
}

// storageIndex lists the space's manifests and reads them concurrently. It does not read
// again what has not changed since old, which can be nil. What old knew stays in the
// result: in doubt a block is in use.
func storageIndex(ctx context.Context, b store.Backend, space string, old *index) (*index, error) {
	var at store.ServerTime
	began := wallClock()
	objs, err := b.List(store.WithServerTime(ctx, &at), fmt.Sprintf("spaces/%s/files/", space))
	if err != nil {
		return nil, fmt.Errorf("pipeline: recover list manifests: %w", err)
	}
	ix := &index{files: map[string]bool{}, blocks: map[string]bool{}, etags: map[string]string{}}
	if !at.Time().IsZero() { // that of the last page; the machine can have slept since the first
		ix.at = at.Time().Add(-max(wallClock().Sub(began), 0))
	}
	if old != nil {
		maps.Copy(ix.files, old.files)
		maps.Copy(ix.blocks, old.blocks)
		maps.Copy(ix.etags, old.etags)
	}
	prefix := fmt.Sprintf("spaces/%s/files/", space)

	type result struct {
		uuid   string
		blocks []proto.Block
		err    error
	}
	results := make([]result, len(objs))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i, o := range objs {
		if !isManifestKey(o.Key, prefix) || o.ETag != "" && ix.etags[o.Key] == o.ETag {
			continue
		}
		wg.Add(1)
		go func(i int, o store.ObjectInfo) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			rc, gerr := b.Get(ctx, o.Key, 0, -1)
			if gerr != nil {
				results[i].err = gerr
				return
			}
			defer rc.Close()
			man, derr := proto.Decode(rc)
			if derr != nil {
				results[i].err = derr
				return
			}
			results[i].uuid = man.FileUUID
			results[i].blocks = man.Blocks
		}(i, o)
	}
	wg.Wait()

	for i, r := range results {
		if r.err != nil {
			// List/get race after unlink: List may briefly return a key whose
			// Get is already NotFound. Skip it — failing the whole index made
			// SpaceRefs retain forever and GC drop unlink candidates.
			if store.IsNotFound(r.err) {
				continue
			}
			return nil, fmt.Errorf("pipeline: recover fetch %s: %w", objs[i].Key, r.err)
		}
		if r.uuid != "" {
			ix.files[r.uuid] = true
			ix.etags[objs[i].Key] = objs[i].ETag
		}
		for _, blk := range r.blocks {
			ix.blocks[blk.Key] = true
		}
	}
	return ix, nil
}

// reconcileRows deletes local meta rows whose manifest is absent from
// storage. Returns how many rows were removed.
func reconcileRows(db *meta.DB, space string, knownUUIDs map[string]bool) (int, error) {
	rows, err := db.ListFiles(space)
	if err != nil {
		return 0, fmt.Errorf("pipeline: recover list rows: %w", err)
	}
	removed := 0
	for _, row := range rows {
		if knownUUIDs[row.FileUUID] {
			continue
		}
		slog.Info("pipeline: recovery removing ghost row (manifest never committed)",
			"space", space, "path", row.Path, "uuid", row.FileUUID)
		if err := db.DeleteFile(space, row.Path); err != nil {
			return removed, fmt.Errorf("pipeline: recover delete ghost %s: %w", row.Path, err)
		}
		removed++
	}
	return removed, nil
}

func isManifestKey(key, prefix string) bool {
	uuid := key[len(prefix):]
	return uuid != "" && !strings.Contains(uuid, "/") && strings.HasSuffix(uuid, ".manifest.json")
}

// deleteOrphans removes unreferenced block objects up to the bound, and for OrphanTime at
// most. Reading stored can have taken long, and the machine can have slept since, so it
// looks at the manifests once more before the first block goes, and at the age of each
// block right before that one goes.
func deleteOrphans(ctx context.Context, b store.Backend, space string, stored *index, opts RecoverOpts) (int, error) {
	parent := ctx
	ctx, cancel := context.WithTimeout(parent, opts.OrphanTime)
	defer cancel()
	timeUp := func() bool { return ctx.Err() != nil && parent.Err() == nil }
	unfinished := func(deleted int64) {
		slog.Warn("pipeline: the clean-up of unused blocks is not finished; the next mount goes on",
			"space", space, "deleted", deleted)
	}

	prefix := proto.BlockKey(space, "")
	var at store.ServerTime
	objs, err := b.List(store.WithServerTime(ctx, &at), prefix)
	if err != nil {
		if timeUp() {
			unfinished(0)
			return 0, nil
		}
		return 0, fmt.Errorf("pipeline: orphan scan list: %w", err)
	}
	var orphans []string
	young := 0
	for _, o := range objs {
		switch key := o.Key[len(prefix):]; {
		case stored.blocks[key]:
		case oldEnough(o.ModTime, at.Time(), opts.MinAge):
			orphans = append(orphans, key)
		default:
			young++
		}
	}
	if young > 0 {
		slog.Info("pipeline: unused blocks are left for a later mount, another machine may be saving a file with them",
			"space", space, "blocks", young, "min_age", opts.MinAge)
	}
	if len(orphans) == 0 {
		return 0, nil
	}
	if stored, err = storageIndex(ctx, b, space, stored); err != nil {
		if timeUp() {
			unfinished(0)
			return 0, nil
		}
		return 0, err
	}
	orphans = slices.DeleteFunc(orphans, func(key string) bool { return stored.blocks[key] })

	var (
		mu               sync.Mutex
		next             int   // of orphans
		running, deleted int64 // together never more than the bound
		wg               sync.WaitGroup
	)
	for range min(orphanWorkers, len(orphans)) {
		wg.Go(func() {
			mu.Lock()
			defer mu.Unlock()
			for next < len(orphans) && running+deleted < opts.MaxOrphanDeletes && ctx.Err() == nil {
				key := orphans[next]
				next++
				running++
				mu.Unlock()
				gone, err := deleteOrphan(ctx, b, space, key, stored.at, opts.MinAge)
				mu.Lock()
				running--
				if gone {
					deleted++
				} else if err != nil && ctx.Err() == nil {
					slog.Error("pipeline: unused block is left", "key", key, "err", err)
				}
			}
		})
	}
	wg.Wait()
	if err := parent.Err(); err != nil {
		return int(deleted), err
	}
	if next < len(orphans) || timeUp() {
		unfinished(deleted)
	}
	return int(deleted), nil
}

const orphanWorkers = 8

// deleteOrphan deletes a block that is in no manifest that was listed at that time, if it
// is old enough.
func deleteOrphan(ctx context.Context, b store.Backend, space, key string, listed time.Time, minAge time.Duration) (bool, error) {
	if minAge > 0 {
		uploaded, _, err := uploadTime(ctx, b, space, key)
		if store.IsNotFound(err) || err == nil && !oldEnough(uploaded, listed, minAge) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	if err := b.Delete(ctx, proto.BlockKey(space, key)); err != nil && !store.IsNotFound(err) {
		return false, err
	}
	return true, nil
}
