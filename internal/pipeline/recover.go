package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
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
	JournalEntries      int
	InterruptedWrites   int // files with stage_block but no later manifest_commit
	StagingFilesRemoved int
	OrphansDeleted      int
	GhostRowsRemoved    int // meta rows whose manifest does not exist in storage
}

// RecoverOpts tunes a sweep; zero values are production defaults.
type RecoverOpts struct {
	MaxOrphanDeletes int64            // bound deletions per sweep (default 1000)
	Now              func() time.Time // injectable clock (tests)
	Log              *slog.Logger     // nil → slog.Default()
}

// Recover runs architecture §5.3 on mount for one space:
//
//  1. Journal replay/clean: entries whose write completed are dropped; files
//     with staged blocks but no newer manifest_commit count as interrupted —
//     nothing to redo (block PUTs are idempotent, manifest commits atomic),
//     only evidence to discard.
//  2. Staging wipe: every spill file under stagingDir/spaces/<space> is stale,
//     because no sessions exist while the daemon is starting.
//  3. Throttled orphan scan: block objects not referenced by any current
//     manifest are deleted up to MaxOrphanDeletes; leftovers wait for the
//     next mount.
func Recover(ctx context.Context, b store.Backend, db *meta.DB,
	space, stagingDir string, opts RecoverOpts,
) (*RecoverStats, error) {
	if opts.MaxOrphanDeletes <= 0 {
		opts.MaxOrphanDeletes = 1000
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	stats := &RecoverStats{}

	manifestUUIDs, referenced, err := storageIndex(ctx, b, space)
	if err != nil {
		return stats, err
	}
	// Meta rows whose manifest is absent from storage are ghosts of writes
	// that never committed: LoadSpace would otherwise resurrect them as files
	// pointing at nonexistent manifests. Storage is the source of truth.
	ghosts, gerr := reconcileRows(db, space, manifestUUIDs)
	if gerr != nil {
		return stats, gerr
	}
	stats.GhostRowsRemoved = ghosts
	if err := replayJournal(db, space, &stats.JournalEntries, &stats.InterruptedWrites); err != nil {
		return stats, err
	}

	removed, wipeErr := wipeStaging(stagingDir, space)
	if wipeErr != nil {
		return stats, wipeErr
	}
	stats.StagingFilesRemoved = removed

	orphans, err := deleteOrphans(ctx, b, space, referenced, opts.MaxOrphanDeletes)
	if err != nil {
		return stats, err
	}
	stats.OrphansDeleted = orphans

	log.Info("pipeline: recovery sweep complete",
		"space", space,
		"journal_entries", stats.JournalEntries,
		"interrupted_writes", stats.InterruptedWrites,
		"ghost_rows_removed", stats.GhostRowsRemoved,
		"staging_files_removed", stats.StagingFilesRemoved,
		"orphans_deleted", stats.OrphansDeleted,
	)
	return stats, nil
}

// replayJournal classifies each file's entries and clears them all: completed
// writes need no further action, interrupted ones only lose their spill files
// (already gone in step 2) and leave idempotent block PUTs for the orphan scan.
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

// storageIndex lists the space's manifests concurrently and returns the set
// of file UUIDs they cover plus every block key they reference.
func storageIndex(ctx context.Context, b store.Backend, space string) (map[string]bool, map[string]bool, error) {
	objs, err := b.List(ctx, fmt.Sprintf("spaces/%s/files/", space))
	if err != nil {
		return nil, nil, fmt.Errorf("pipeline: recover list manifests: %w", err)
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
		if !isManifestKey(o.Key, prefix) {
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

	keys := make(map[string]bool)
	uuidSet := make(map[string]bool)
	for i, r := range results {
		if r.err != nil {
			// List/get race after unlink: List may briefly return a key whose
			// Get is already NotFound. Skip it — failing the whole index made
			// SpaceRefs retain forever and GC drop unlink candidates.
			if store.IsNotFound(r.err) {
				continue
			}
			return nil, nil, fmt.Errorf("pipeline: recover fetch %s: %w", objs[i].Key, r.err)
		}
		if r.uuid != "" {
			uuidSet[r.uuid] = true
		}
		for _, blk := range r.blocks {
			keys[blk.Key] = true
		}
	}
	return uuidSet, keys, nil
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

// wipeStaging removes stale spill files of this space. At mount time no
// session exists, so everything under staging/spaces/<space> is debris from a
// previous process (ADR-014).
func wipeStaging(stagingDir, space string) (int, error) {
	dir := filepath.Join(stagingDir, "spaces", space)
	ents, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("pipeline: staging read %s: %w", dir, err)
	}
	removed := 0
	for _, e := range ents {
		if e.IsDir() {
			continue // defensive: never recurse into surprises
		}
		if rmErr := os.Remove(filepath.Join(dir, e.Name())); rmErr != nil && !os.IsNotExist(rmErr) {
			return removed, fmt.Errorf("pipeline: staging remove %s: %w", e.Name(), rmErr)
		}
		removed++
	}
	return removed, nil
}

// deleteOrphans removes unreferenced block objects up to the bound.
func deleteOrphans(ctx context.Context, b store.Backend, space string,
	referenced map[string]bool, maxDeletes int64,
) (int, error) {
	objs, err := b.List(ctx, fmt.Sprintf("spaces/%s/blocks/", space))
	if err != nil {
		return 0, fmt.Errorf("pipeline: orphan scan list: %w", err)
	}
	deleted := 0
	for _, o := range objs {
		key := o.Key[len(fmt.Sprintf("spaces/%s/blocks/", space)):]
		if referenced[key] {
			continue
		}
		if int64(deleted) >= maxDeletes {
			slog.Warn("pipeline: orphan sweep bound reached; leftovers deferred",
				"space", space, "remaining", len(objs)-deleted)
			break
		}
		if derr := b.Delete(ctx, o.Key); derr != nil && !store.IsNotFound(derr) {
			slog.Error("pipeline: orphan delete failed", "key", o.Key, "err", derr)
			continue
		}
		deleted++
	}
	return deleted, nil
}
