package store

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

var errMemoryClosed = errors.New("store: memory backend closed")

// Memory is an in-memory Backend for unit tests and credential-free runs.
type Memory struct {
	mu      sync.RWMutex
	objects map[string][]byte
	etags   map[string]string
	mtimes  map[string]time.Time
	closed  bool
	clock   func() time.Time
}

func NewMemory() *Memory {
	return &Memory{
		clock:   time.Now,
		objects: map[string][]byte{},
		etags:   map[string]string{},
		mtimes:  map[string]time.Time{},
	}
}

// SetClock replaces the clock that ModTime and ServerTime come from. A test can
// so let days pass, or have a server whose time is wrong.
func (m *Memory) SetClock(clock func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clock = clock
}

func (m *Memory) Probe(ctx context.Context) error { return m.status(ctx) }

func (m *Memory) status(ctx context.Context) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return errMemoryClosed
	}
	ReportServerTime(ctx, m.clock())
	return nil
}

func (m *Memory) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	if err := m.status(ctx); err != nil {
		return err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("store: read body for %s: %w", key, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setLocked(key, data)
	return nil
}

// setLocked stores data. Like S3, the ETag is the MD5 of the content.
func (m *Memory) setLocked(key string, data []byte) string {
	sum := md5.Sum(data)
	etag := hex.EncodeToString(sum[:])
	m.objects[key] = data
	m.etags[key] = etag
	m.mtimes[key] = m.clock()
	return etag
}

func (m *Memory) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	return m.putIf(ctx, key, body, func(_ string, exists bool) bool { return !exists })
}

func (m *Memory) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	if err := checkMatchETag(key, etag); err != nil {
		return "", err
	}
	return m.putIf(ctx, key, body, func(cur string, exists bool) bool { return exists && cur == etag })
}

func (m *Memory) putIf(ctx context.Context, key string, body []byte, ok func(etag string, exists bool) bool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("store: put %s: %w", key, err)
	}
	if err := checkKey(key, key); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return "", errMemoryClosed
	}
	ReportServerTime(ctx, m.clock())
	etag, exists := m.etags[key]
	if !ok(etag, exists) {
		return "", fmt.Errorf("%w: put %s", ErrPreconditionFailed, key)
	}
	return m.setLocked(key, bytes.Clone(body)), nil
}

func (m *Memory) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	rc, _, err := m.GetWithInfo(ctx, key, off, length)
	return rc, err
}

func (m *Memory) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectInfo{}, fmt.Errorf("store: get %s: %w", key, err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	ReportServerTime(ctx, m.clock())
	data, ok := m.objects[key]
	if !ok {
		return nil, ObjectInfo{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	start, end, err := clampRange(key, off, length, int64(len(data)))
	if err != nil {
		return nil, ObjectInfo{}, err
	}
	// Copy so concurrent writers cannot mutate what the reader sees.
	snapshot := make([]byte, end-start)
	copy(snapshot, data[start:end])
	return io.NopCloser(bytes.NewReader(snapshot)), m.infoLocked(key), nil
}

func (m *Memory) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ReportServerTime(ctx, m.clock())
	if _, ok := m.objects[key]; !ok {
		return ObjectInfo{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return m.infoLocked(key), nil
}

func (m *Memory) infoLocked(key string) ObjectInfo {
	return ObjectInfo{
		Key:     key,
		Size:    int64(len(m.objects[key])),
		ETag:    m.etags[key],
		ModTime: m.mtimes[key],
	}
}

func (m *Memory) Delete(ctx context.Context, key string) error {
	if err := m.status(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	delete(m.etags, key)
	delete(m.mtimes, key)
	return nil
}

func (m *Memory) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return m.ListAfter(ctx, prefix, "", 0)
}

func (m *Memory) ListAfter(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("store: list %s: %w", prefix, err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	ReportServerTime(ctx, m.clock())
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) && (after == "" || k > after) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]ObjectInfo, 0, len(keys))
	for _, k := range keys {
		out = append(out, m.infoLocked(k))
	}
	return out, nil
}

func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.objects = map[string][]byte{}
	m.etags = map[string]string{}
	m.mtimes = map[string]time.Time{}
	return nil
}
