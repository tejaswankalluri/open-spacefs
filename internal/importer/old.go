package importer

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const (
	listPage = 1000
	// maxManifest is the largest manifest read. It has room for a file of 20 TB.
	maxManifest = 1 << 30
	// manifestBytes bounds the manifests that are in memory at the same time. A
	// larger one is read alone.
	manifestBytes = 64 << 20
	// entryBytes is less than a block takes in a manifest, for each comma it has,
	// and freeCommas more than there can be in the rest, which has a path. A
	// manifest of empty blocks would else take many times its size in memory.
	entryBytes = 16
	freeCommas = 8192

	// recently is how long after a write to the old drive the report asks whether
	// all old clients are stopped.
	recently = time.Hour

	// maxFailures is how many manifests may fail for other reasons than their
	// content before the import gives up: then the connection is at fault.
	maxFailures = 20

	readAttempts = 4
	readTimeout  = 2 * time.Minute

	manifestSuffix = ".manifest.json"
)

func filesPrefix(space string) string  { return "spaces/" + space + "/files/" }
func blocksPrefix(space string) string { return "spaces/" + space + "/blocks/" }

// block is one entry of a file's block list. It is small, as there are millions.
type block struct {
	hash pack.Hash
	size int32
}

// oldFile is what a valid manifest says.
type oldFile struct {
	key    string
	etag   string
	mod    time.Time // of the manifest, by the server's clock
	path   string
	size   int64
	mtime  int64 // Unix nanoseconds
	blocks []block
}

func (f *oldFile) sum() [32]byte {
	var l listSum
	for _, b := range f.blocks {
		l.add(b.hash, int64(b.size))
	}
	return l.done()
}

func (f *oldFile) chunks(from, to int) []metalog.Chunk {
	out := make([]metalog.Chunk, 0, to-from)
	for _, b := range f.blocks[from:to] {
		out = append(out, metalog.LegacyChunk(b.hash, int64(b.size)))
	}
	return out
}

// manifest is what is known about one manifest object.
type manifest struct {
	etag    string // of the version that was read, "" if none was
	mod     time.Time
	gone    bool // listed, but not found
	file    *oldFile
	problem *Problem
	notices []Problem
}

// oldDrive reads a space of storage v1 and v2. It never writes.
type oldDrive struct {
	b        store.Backend
	space    string
	parallel int
	progress func(phase string, done, total int)
	delay    time.Duration // before the first repetition of a request
	now      func() time.Time

	manifests map[string]*manifest
	strays    []Problem
	fenced    bool
	newest    time.Time // when the last manifest or block was written
}

// listing is the list of manifests at some moment.
type listing struct {
	objs   []store.ObjectInfo
	strays []Problem
	fenced bool
}

func (o *oldDrive) list(ctx context.Context) (*listing, error) {
	l := &listing{}
	prefix := filesPrefix(o.space)
	err := o.pages(ctx, prefix, func(objs []store.ObjectInfo) {
		for _, obj := range objs {
			id, ok := strings.CutSuffix(strings.TrimPrefix(obj.Key, prefix), manifestSuffix)
			switch {
			case obj.Key == FenceKey(o.space):
				l.fenced = true
			case !ok || id == "" || strings.Contains(id, "/"):
				l.strays = append(l.strays, Problem{Kind: Stray, Key: obj.Key, Detail: fmt.Sprintf("%d bytes", obj.Size)})
			default:
				l.objs = append(l.objs, obj)
			}
		}
	})
	return l, err
}

// pages calls fn with all objects under prefix.
func (o *oldDrive) pages(ctx context.Context, prefix string, fn func([]store.ObjectInfo)) error {
	after := ""
	for {
		var objs []store.ObjectInfo
		err := o.retry(ctx, func(ctx context.Context) (err error) {
			objs, err = o.b.ListAfter(ctx, prefix, after, listPage)
			return err
		})
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		fn(objs)
		if len(objs) < listPage {
			return nil
		}
		after = objs[len(objs)-1].Key
	}
}

// retry repeats a read that failed for a reason that may pass.
func (o *oldDrive) retry(ctx context.Context, fn func(context.Context) error) error {
	for n := 0; ; n++ {
		rctx, cancel := context.WithTimeout(ctx, readTimeout)
		err := fn(rctx)
		cancel()
		if err == nil || store.IsNotFound(err) || n+1 == readAttempts || ctx.Err() != nil {
			return err
		}
		d := o.delay << (2 * n)
		t := time.NewTimer(d/2 + rand.N(d/2+1))
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
}

// changes compares what was read with a newer listing. It returns one notice for
// each manifest that is not the same any more.
func (o *oldDrive) changes(l *listing) []Problem {
	var out []Problem
	add := func(key, path, detail string) {
		out = append(out, Problem{Kind: Changed, Key: key, Path: path, Detail: detail})
	}
	left := make(map[string]*manifest, len(o.manifests))
	for k, m := range o.manifests {
		left[k] = m
	}
	for _, obj := range l.objs {
		m := left[obj.Key]
		delete(left, obj.Key)
		switch {
		case m == nil:
			add(obj.Key, "", "added")
		case m.gone:
			add(obj.Key, "", "deleted and added")
		// A manifest that could not be read is tried again in the next run, and one
		// that is only as old as before has not changed.
		case m.etag != "" && m.etag != obj.ETag || !m.mod.Equal(obj.ModTime):
			add(obj.Key, m.path(), "written")
		}
	}
	for k, m := range left {
		if !m.gone {
			add(k, m.path(), "deleted")
		}
	}
	return out
}

func (m *manifest) path() string {
	if m.file != nil {
		return m.file.path
	}
	return ""
}

// read brings o.manifests up to l. It reads only what it does not have yet.
func (o *oldDrive) read(ctx context.Context, l *listing) error {
	old := o.manifests
	o.manifests = make(map[string]*manifest, len(l.objs))
	o.strays, o.fenced = l.strays, l.fenced
	var todo []store.ObjectInfo
	for _, obj := range l.objs {
		if m := old[obj.Key]; m != nil && m.etag != "" && m.etag == obj.ETag {
			m.mod = obj.ModTime
			if m.file != nil {
				m.file.mod = obj.ModTime
			}
			o.manifests[obj.Key] = m
		} else {
			todo = append(todo, obj)
		}
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(o.parallel)
	room := semaphore.NewWeighted(manifestBytes)
	var mu sync.Mutex
	done, failures := 0, 0
	for _, obj := range todo {
		weight := min(max(obj.Size, 1), manifestBytes)
		if room.Acquire(gctx, weight) != nil {
			break
		}
		g.Go(func() error {
			defer room.Release(weight)
			m, err := o.readOne(gctx, obj)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if gctx.Err() != nil {
					return err
				}
				if failures++; failures > maxFailures {
					return fmt.Errorf("importer: more than %d manifests cannot be read, the last because of: %w", maxFailures, err)
				}
				m = &manifest{problem: &Problem{Kind: Unreadable, Key: obj.Key, Detail: err.Error(), etag: obj.ETag}}
			}
			m.mod = obj.ModTime
			if m.file != nil {
				m.file.mod = obj.ModTime
			}
			o.manifests[obj.Key] = m
			done++
			o.progress("read", done, len(todo))
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (o *oldDrive) readOne(ctx context.Context, obj store.ObjectInfo) (*manifest, error) {
	tooLarge := func(info store.ObjectInfo) *manifest {
		return &manifest{etag: info.ETag, problem: &Problem{
			Kind: TooLarge, Key: obj.Key, etag: info.ETag, Detail: fmt.Sprintf("the manifest has %d bytes", info.Size),
		}}
	}
	if obj.Size > maxManifest {
		return tooLarge(obj), nil
	}
	var data []byte
	var info store.ObjectInfo
	err := o.retry(ctx, func(ctx context.Context) error {
		rc, i, err := o.b.GetWithInfo(ctx, obj.Key, 0, 0)
		if err != nil {
			return err
		}
		defer rc.Close()
		if info = i; i.Size > maxManifest {
			return nil
		}
		// The size tells an answer that broke off from a manifest that is stored
		// incompletely.
		data = make([]byte, i.Size)
		if _, err := io.ReadFull(rc, data); err != nil {
			return fmt.Errorf("read %s: %w", obj.Key, err)
		}
		return nil
	})
	if store.IsNotFound(err) {
		return &manifest{gone: true}, nil
	}
	if err != nil {
		return nil, err
	}
	if info.Size > maxManifest {
		return tooLarge(info), nil
	}
	m := parseManifest(o.space, obj.Key, data)
	m.etag = info.ETag
	if m.file != nil {
		m.file.etag = info.ETag
	}
	if m.problem != nil {
		m.problem.etag = info.ETag
	}
	return m, nil
}

// parseManifest checks everything about a manifest that can be seen from it
// alone.
func parseManifest(space, key string, data []byte) *manifest {
	bad := func(k Kind, path string, format string, args ...any) *manifest {
		return &manifest{problem: &Problem{Kind: k, Key: key, Path: path, Detail: fmt.Sprintf(format, args...)}}
	}
	if n := bytes.Count(data, []byte(",")); n > freeCommas+len(data)/entryBytes {
		return bad(Damaged, recoverPath(data), "too many entries for its size")
	}
	// What the old client makes of it decides, but it accepts some things that
	// should not pass unnoticed.
	man, err := proto.Decode(bytes.NewReader(data))
	if err != nil {
		return bad(refusal(data), recoverPath(data), "%v", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(new(proto.Manifest)); err != nil {
		return bad(Newer, man.Path, "%v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return bad(Damaged, man.Path, "data after the end")
	}
	if want := proto.ManifestKey(space, man.FileUUID); want != key {
		return bad(WrongID, man.Path, "it has the ID %s", man.FileUUID)
	}
	for i, name := range strings.Split(man.Path, "/") {
		switch {
		case len(name) > metalog.MaxName:
			return bad(BadName, man.Path, "a name of %d bytes, %d are possible", len(name), metalog.MaxName)
		case strings.Contains(name, "\x00"):
			return bad(BadName, man.Path, "a zero byte in a name")
		case i == 0 && name == GuardName:
			return bad(BadName, man.Path, "the import needs this name itself")
		}
	}
	if pages := (len(man.Blocks) + pageChunks - 1) / pageChunks; pages > metalog.MaxPages {
		return bad(TooLarge, man.Path, "%d blocks", len(man.Blocks))
	}

	m := &manifest{file: &oldFile{key: key, path: man.Path, size: man.Size, blocks: make([]block, len(man.Blocks))}}
	for i, b := range man.Blocks {
		h, err := pack.ParseHash(b.Key)
		if err != nil || b.Len < 1 || b.Len > metalog.MaxLegacyChunk {
			return bad(Damaged, man.Path, "block %d: key %q, %d bytes", i, b.Key, b.Len)
		}
		m.file.blocks[i] = block{h, int32(b.Len)}
	}
	if man.Space != space {
		m.notices = append(m.notices, Problem{Kind: OtherSpace, Key: key, Path: man.Path, Detail: man.Space})
	}
	if strings.Contains(man.Path, "\uFFFD") {
		m.notices = append(m.notices, Problem{Kind: LostName, Key: key, Path: man.Path})
	}
	const most = math.MaxInt64 / int64(time.Second)
	sec := min(max(man.MtimeUnix, -most), most)
	if sec != man.MtimeUnix {
		m.notices = append(m.notices, Problem{Kind: OddTime, Key: key, Path: man.Path, Detail: fmt.Sprintf("%d s after 1970", man.MtimeUnix)})
	}
	m.file.mtime = sec * int64(time.Second)
	return m
}

// recoverPath returns the path in a manifest that is not valid, perhaps not even
// JSON after some point. It is "" if there is none. It is only good for telling a
// person which file it is about.
func recoverPath(data []byte) string {
	dec := json.NewDecoder(bytes.NewReader(data))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return ""
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return ""
		}
		if key == "path" {
			t, _ := dec.Token()
			path, _ := t.(string)
			return path
		}
		var skip json.RawMessage
		if dec.Decode(&skip) != nil {
			return ""
		}
	}
	return ""
}

// refusal says why proto.Decode refused data.
func refusal(data []byte) Kind {
	var m struct {
		Path      string `json:"path"`
		ChunkHash string `json:"chunk_hash"`
		FileHash  string `json:"file_hash"`
	}
	if json.Unmarshal(data, &m) != nil {
		return Damaged
	}
	if m.ChunkHash != "" && m.ChunkHash != proto.ChunkHashSHA256 ||
		m.FileHash != "" && !strings.HasPrefix(m.FileHash, proto.FileHashPrefix) {
		return Newer
	}
	for _, name := range strings.Split(m.Path, "/") {
		if name == "" || name == "." || name == ".." {
			return BadPath
		}
	}
	return Damaged
}

// blockSizes lists the blocks and returns the sizes of those the manifests use,
// -1 for one that is missing. It must run after the manifests were read: the old
// client stores blocks first.
func (o *oldDrive) blockSizes(ctx context.Context) (map[pack.Hash]int64, error) {
	sizes := map[pack.Hash]int64{}
	for _, m := range o.manifests {
		if m.file != nil {
			for _, b := range m.file.blocks {
				sizes[b.hash] = -1
			}
		}
	}
	o.newest = time.Time{}
	for _, m := range o.manifests {
		if m.mod.After(o.newest) {
			o.newest = m.mod
		}
	}
	err := o.eachBlock(ctx, func(h pack.Hash, size int64) {
		if _, ok := sizes[h]; ok {
			sizes[h] = size
		}
	})
	return sizes, err
}

func (o *oldDrive) eachBlock(ctx context.Context, fn func(pack.Hash, int64)) error {
	prefix := blocksPrefix(o.space)
	return o.pages(ctx, prefix, func(objs []store.ObjectInfo) {
		for _, obj := range objs {
			if obj.ModTime.After(o.newest) {
				o.newest = obj.ModTime
			}
			if h, err := pack.ParseHash(strings.TrimPrefix(obj.Key, prefix)); err == nil {
				fn(h, obj.Size)
			}
		}
	})
}

// warnings returns what is to be said about the drive as a whole.
func (o *oldDrive) warnings() []string {
	out := []string{WarnNotChecked, WarnNotInBucket}
	if !o.fenced {
		out = append(out, WarnNoFence)
	}
	if o.now().Sub(o.newest) < recently {
		out = append(out, fmt.Sprintf("The old drive was last written to at %s. Make sure that ospacefs is stopped on every computer that had it mounted.", stamp(o.newest)))
	}
	return out
}

// folder is a folder of the old drive. There are no objects for folders; they
// follow from the paths of the files.
type folder struct {
	path   string
	name   string
	parent int32 // index, -1 for the top
	mtime  int64
}

// tree is what the new drive has to look like.
type tree struct {
	folders []folder // parents first
	files   []*oldFile
	in      []int32 // the folder of each file
	mtime   int64   // of the top folder
	bytes   int64
	kept    map[pack.Hash]int64 // blocks of leftovers, which must stay, too
}

func baseName(path string) string { return path[strings.LastIndexByte(path, '/')+1:] }

// noTime is the time of a folder without files.
const noTime = math.MinInt64

// build decides which files are imported. The others are problems.
func (o *oldDrive) build(sizes map[pack.Hash]int64) (*tree, []Problem) {
	var problems []Problem
	files := make([]*oldFile, 0, len(o.manifests))
	for _, m := range o.manifests {
		if m.file != nil {
			files = append(files, m.file)
		}
	}
	problem := func(f *oldFile, k Kind, format string, args ...any) Problem {
		return Problem{Kind: k, Key: f.key, Path: f.path, Detail: fmt.Sprintf(format, args...), etag: f.etag}
	}

	// Of several files with one path the old client shows the one whose manifest
	// was written last, and of those the one with the last key. If that one lacks
	// blocks, the next is imported.
	slices.SortFunc(files, func(a, b *oldFile) int {
		return cmp.Or(strings.Compare(a.path, b.path), b.mod.Compare(a.mod), strings.Compare(b.key, a.key))
	})
	type loser struct {
		Problem
		mod time.Time
	}
	var losers []loser
	kept := files[:0]
	for _, f := range files {
		var missing, wrong, firstMissing, firstWrong int
		for i, b := range f.blocks {
			switch size, ok := sizes[b.hash]; {
			case !ok || size < 0:
				if missing++; missing == 1 {
					firstMissing = i
				}
			case size != int64(b.size):
				if wrong++; wrong == 1 {
					firstWrong = i
				}
			}
		}
		switch {
		case missing > 0:
			losers = append(losers, loser{problem(f, MissingBlock, "%d of %d, the first is %s",
				missing, len(f.blocks), f.blocks[firstMissing].hash), f.mod})
		case wrong > 0:
			b := f.blocks[firstWrong]
			losers = append(losers, loser{problem(f, WrongBlockSize, "%d of %d, the first is %s with %d bytes in place of %d",
				wrong, len(f.blocks), b.hash, sizes[b.hash], b.size), f.mod})
		case len(kept) > 0 && kept[len(kept)-1].path == f.path:
			losers = append(losers, loser{problem(f, SamePath, "written %s", stamp(f.mod)), f.mod})
		default:
			kept = append(kept, f)
		}
	}
	files = kept

	t := &tree{mtime: noTime}
	index := map[string]int32{"": -1}
	var enter func(path string) int32
	enter = func(path string) int32 {
		if i, ok := index[path]; ok {
			return i
		}
		up := int32(-1)
		if i := strings.LastIndexByte(path, '/'); i >= 0 {
			up = enter(path[:i])
		}
		t.folders = append(t.folders, folder{path: path, name: baseName(path), parent: up, mtime: noTime})
		index[path] = int32(len(t.folders) - 1)
		return index[path]
	}
	for _, f := range files {
		if i := strings.LastIndexByte(f.path, '/'); i >= 0 {
			enter(f.path[:i])
		}
	}
	for _, f := range files {
		if _, ok := index[f.path]; ok {
			problems = append(problems, problem(f, FileIsFolder, "the folder is imported"))
			continue
		}
		dir := int32(-1)
		if i := strings.LastIndexByte(f.path, '/'); i >= 0 {
			dir = index[f.path[:i]]
		}
		t.files, t.in = append(t.files, f), append(t.in, dir)
		t.bytes += f.size
		// The old client shows folders as old as the newest file in them.
		t.mtime = max(t.mtime, f.mtime)
		for d := dir; d >= 0 && t.folders[d].mtime < f.mtime; d = t.folders[d].parent {
			t.folders[d].mtime = f.mtime
		}
	}

	// Say for each of the others what is in its place.
	for _, m := range o.manifests {
		if m.problem != nil {
			losers = append(losers, loser{*m.problem, m.mod})
		}
	}
	for _, l := range losers {
		p := l.Problem
		if i, ok := t.find(p.Path); ok {
			f := t.files[i]
			p.Imported, p.with, p.when = f.key, f.etag, stamp(f.mod)
			p.order = [...]string{olderVersion, sameTime, newerVersion}[f.mod.Compare(l.mod)+1]
		}
		problems = append(problems, p)
	}
	return t, problems
}

// explain joins the problems of the old drive with those of the comparison, and says
// for each file that was not imported what is in its place.
func explain(old, compared []Problem) []Problem {
	taken := map[string]bool{} // manifests that are not imported after all
	kept := map[string]bool{}  // paths
	for _, p := range compared {
		switch p.Kind {
		case InTheWay:
			taken[p.Key] = true
		case Leftover, LeftoverNoData:
			kept[p.Path] = true
		}
	}
	out := make([]Problem, 0, len(old)+len(compared))
	for _, p := range old {
		if taken[p.Imported] {
			p.Imported, p.with, p.order = "", "", ""
		}
		switch {
		case p.Kind == Emptied || p.Kind == FileIsFolder:
		case p.order == sameTime:
			p.Detail += fmt.Sprintf("; imported is %s, written at the same time, please check which one is right", p.Imported)
		case p.order == newerVersion:
			p.Detail += fmt.Sprintf("; imported is the newer %s of %s", p.Imported, p.when)
		case p.order == olderVersion:
			p.Detail += fmt.Sprintf("; imported is an OLDER version, %s of %s, please check it", p.Imported, p.when)
		case p.Path == "":
			p.Detail += "; nobody can tell which file this is, and an OLDER version of it may have been imported"
		case kept[p.Path]:
			p.Detail += "; the new drive keeps what an earlier import brought for this path"
		default:
			p.Detail += "; no file is imported for this path"
		}
		p.when = ""
		out = append(out, p)
	}
	return append(out, compared...)
}

// find returns the index of the file with this path. The files are sorted by it.
func (t *tree) find(path string) (int, bool) {
	return slices.BinarySearchFunc(t.files, path, func(f *oldFile, p string) int { return strings.Compare(f.path, p) })
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }
