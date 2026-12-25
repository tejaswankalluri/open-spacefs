package fence

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

const space = "sp"

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil))) // the old code logs every step
	os.Exit(m.Run())
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func put(t testing.TB, b store.Backend, key, data string) {
	t.Helper()
	check(t, b.Put(context.Background(), key, strings.NewReader(data), int64(len(data))))
}

// Programs in use know the fence by these bytes. Changed ones would be a second fence
// beside the first.
func TestFenceStaysTheSame(t *testing.T) {
	if got := Key("photos"); got != "spaces/photos/files/MOVED-TO-STORAGE-V3-PLEASE-UPDATE-OSPACEFS.manifest.json" {
		t.Error(got)
	}
	if Body != `{"moved":"This drive uses storage v3. Update ospacefs on this machine. Do not delete this file, it protects the data."}`+"\n" {
		t.Error(Body)
	}
}

func TestWrite(t *testing.T) {
	ctx, mem := context.Background(), store.NewMemory()
	want := func(want bool) {
		t.Helper()
		if got, err := Present(ctx, mem, space); err != nil || got != want {
			t.Errorf("present: %v, %v, want %v", got, err, want)
		}
	}
	want(false)
	check(t, Write(ctx, mem, "other"))
	want(false)
	check(t, Write(ctx, mem, space))
	want(true)
	before, err := mem.Stat(ctx, Key(space))
	check(t, err)
	check(t, Write(ctx, mem, space))
	if after, err := mem.Stat(ctx, Key(space)); err != nil || after != before {
		t.Errorf("written twice: %+v, then %+v, %v", before, after, err)
	}
}

func TestHasOldFiles(t *testing.T) {
	for _, c := range []struct {
		name string
		keys []string
		want bool
	}{
		{"nothing", nil, false},
		{"a file that is listed after the fence", []string{proto.ManifestKey(space, "a")}, true},
		{"a file that is listed before the fence", []string{proto.ManifestKey(space, "0")}, true},
		{"a block without a file", []string{proto.BlockKey(space, "00")}, true},
		{"a drive of v3", []string{metalog.RootKey(space)}, false},
		{"files of another drive", []string{proto.ManifestKey(space+"2", "id"), proto.BlockKey("s", "00")}, false},
	} {
		for _, fenced := range []bool{false, true} {
			mem := store.NewMemory()
			for _, key := range c.keys {
				put(t, mem, key, "{}")
			}
			if fenced {
				check(t, Write(context.Background(), mem, space))
			}
			if got, err := HasOldFiles(context.Background(), mem, space); err != nil || got != c.want {
				t.Errorf("%s, fence %v: %v, %v", c.name, fenced, got, err)
			}
		}
	}
}

// failing has no network for requests with one key or prefix.
type failing struct {
	store.Backend
	at string
}

var errNet = errors.New("no network")

func (f failing) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if key == f.at {
		return store.ObjectInfo{}, errNet
	}
	return f.Backend.Stat(ctx, key)
}

func (f failing) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	if key == f.at {
		return "", errNet
	}
	return f.Backend.PutIfAbsent(ctx, key, body)
}

func (f failing) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	if prefix == f.at {
		return nil, errNet
	}
	return f.Backend.ListAfter(ctx, prefix, after, limit)
}

// A failed look is not an answer.
func TestErrors(t *testing.T) {
	ctx, mem := context.Background(), store.NewMemory()
	b := failing{mem, Key(space)}
	if err := Write(ctx, b, space); !errors.Is(err, errNet) {
		t.Errorf("Write: %v", err)
	}
	if _, err := Present(ctx, b, space); !errors.Is(err, errNet) {
		t.Errorf("Present: %v", err)
	}
	for _, dir := range []string{"files/", "blocks/"} {
		if _, err := HasOldFiles(ctx, failing{mem, "spaces/" + space + "/" + dir}, space); !errors.Is(err, errNet) {
			t.Errorf("HasOldFiles without %s: %v", dir, err)
		}
	}
}

// The rest is about programs of v1 and v2. When their code goes, these tests go too. The
// programs stay in use, so the fence has to stay.

// oldDrive makes a drive with a file, and with a block that no file uses.
func oldDrive(t *testing.T) (b *store.Memory, file, orphan string) {
	t.Helper()
	b = store.NewMemory()
	file, orphan = pack.Sum([]byte("file")).String(), pack.Sum([]byte("orphan")).String()
	put(t, b, proto.BlockKey(space, file), "file")
	put(t, b, proto.BlockKey(space, orphan), "orphan")
	man := &proto.Manifest{
		Version: 1, FileUUID: "id", Space: space, Path: "a", Size: 4, BlockSize: 512 << 10, MtimeUnix: 1,
		Blocks: []proto.Block{{Key: file, Len: 4}},
	}
	var buf bytes.Buffer
	check(t, man.Encode(&buf))
	put(t, b, proto.ManifestKey(space, "id"), buf.String())
	return b, file, orphan
}

func openDB(t *testing.T) *meta.DB {
	t.Helper()
	db, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	check(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func wantBlock(t *testing.T, b store.Backend, hash string, want bool) {
	t.Helper()
	if _, err := b.Stat(context.Background(), proto.BlockKey(space, hash)); (err == nil) != want {
		t.Errorf("block %.8s: %v, want it to be there: %v", hash, err, want)
	}
}

func TestOldProgramDoesNotMount(t *testing.T) {
	b, _, _ := oldDrive(t)
	_, err := fscore.LoadSpace(context.Background(), b, openDB(t), space)
	check(t, err)
	check(t, Write(context.Background(), b, space))
	if _, err := fscore.LoadSpace(context.Background(), b, openDB(t), space); err == nil || !strings.Contains(err.Error(), "PLEASE-UPDATE-OSPACEFS") {
		t.Errorf("got %v", err)
	}
}

// It cleans up before it finds out that it cannot mount the drive.
func TestOldProgramDeletesNothing(t *testing.T) {
	sweep := func(t *testing.T, b store.Backend) error {
		_, err := pipeline.Recover(context.Background(), b, openDB(t), space, t.TempDir(), pipeline.RecoverOpts{MinAge: -1})
		return err
	}
	collect := func(t *testing.T, b store.Backend, hash string) {
		gc := pipeline.NewGC(b, 0, pipeline.NewSpaceRefs(b, space, time.Minute, 0))
		gc.EnqueueUnlink(space, []string{hash})
		gc.Close() // looks at what is waiting
	}
	t.Run("when it starts", func(t *testing.T) {
		b, file, orphan := oldDrive(t)
		check(t, Write(context.Background(), b, space))
		if err := sweep(t, b); err == nil {
			t.Error("the clean-up ran")
		}
		wantBlock(t, b, orphan, true)
		// Not even if its manifests are gone, when all blocks seem to be unused.
		check(t, b.Delete(context.Background(), proto.ManifestKey(space, "id")))
		if err := sweep(t, b); err == nil {
			t.Error("the clean-up ran")
		}
		wantBlock(t, b, file, true)
		check(t, b.Delete(context.Background(), Key(space)))
		check(t, sweep(t, b))
		wantBlock(t, b, file, false) // so it was the fence
		wantBlock(t, b, orphan, false)
	})
	t.Run("while it runs", func(t *testing.T) {
		b, _, orphan := oldDrive(t)
		check(t, Write(context.Background(), b, space))
		collect(t, b, orphan)
		wantBlock(t, b, orphan, true)
		check(t, b.Delete(context.Background(), Key(space)))
		collect(t, b, orphan)
		wantBlock(t, b, orphan, false)
	})
}
