package store

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

// Memory is an in-memory Backend for unit tests and credential-free runs.
type Memory struct {
	mu      sync.RWMutex
	objects map[string][]byte
	etags   map[string]string
	mtimes  map[string]time.Time
	closed  bool
}

func NewMemory() *Memory {
	return &Memory{
		objects: map[string][]byte{},
		etags:   map[string]string{},
		mtimes:  map[string]time.Time{},
	}
}

func (m *Memory) Probe(_ context.Context) error { return m.status() }

func (m *Memory) status() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return fmt.Errorf("store: memory backend closed")
	}
	return nil
}

func (m *Memory) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	if err := m.status(); err != nil {
		return err
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("store: read body for %s: %w", key, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = data
	m.etags[key] = fmt.Sprintf("mem-%x", len(data))
	m.mtimes[key] = time.Now()
	return nil
}

func (m *Memory) Get(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	start, end, err := clampRange(key, off, length, int64(len(data)))
	if err != nil {
		return nil, err
	}
	// Copy so concurrent writers cannot mutate what the reader sees.
	snapshot := make([]byte, end-start)
	copy(snapshot, data[start:end])
	return io.NopCloser(bytes.NewReader(snapshot)), nil
}

func (m *Memory) Stat(_ context.Context, key string) (ObjectInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data, ok := m.objects[key]
	if !ok {
		return ObjectInfo{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return ObjectInfo{
		Key:     key,
		Size:    int64(len(data)),
		ETag:    m.etags[key],
		ModTime: m.mtimes[key],
	}, nil
}

func (m *Memory) Delete(_ context.Context, key string) error {
	if err := m.status(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	delete(m.etags, key)
	delete(m.mtimes, key)
	return nil
}

func (m *Memory) List(_ context.Context, prefix string) ([]ObjectInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]ObjectInfo, 0, len(keys))
	for _, k := range keys {
		out = append(out, ObjectInfo{
			Key:     k,
			Size:    int64(len(m.objects[k])),
			ETag:    m.etags[k],
			ModTime: m.mtimes[k],
		})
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
