package s3test

import (
	"bufio"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Object is one of the bucket. Its data does not change; a PUT makes a new one.
type Object struct {
	ETag     string
	Modified time.Time
	Size     int64

	data []byte
	file string // where the data is instead, after headerLen bytes
}

const headerLen = 4096

func newObject(data []byte, at time.Time) Object {
	sum := md5.Sum(data)
	return Object{ETag: `"` + hex.EncodeToString(sum[:]) + `"`, Modified: at, Size: int64(len(data)), data: data}
}

// open returns the data. What it returns stays the same, also if the object is replaced or
// deleted then, so the caller needs the lock of the server only for this call.
func (o *Object) open() (content, error) {
	if o.file == "" {
		return content{data: o.data}, nil
	}
	f, err := os.Open(o.file)
	return content{file: f}, err
}

type content struct {
	data []byte
	file *os.File
}

func (c content) close() {
	if c.file != nil {
		c.file.Close()
	}
}

// read returns n bytes from off, and ends c.
func (c content) read(off, n int64) ([]byte, error) {
	if c.file == nil {
		return c.data[off : off+n], nil
	}
	defer c.close()
	data := make([]byte, n)
	if n == 0 {
		return data, nil
	}
	_, err := c.file.ReadAt(data, headerLen+off)
	return data, err
}

// bucket has its objects in memory, or in a folder with one file for each.
type bucket struct {
	dir     string
	objects map[string]Object
}

func openBucket(dir string) (bucket, error) {
	b := bucket{dir, map[string]Object{}}
	if dir == "" {
		return b, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return b, err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return b, err
	}
	for _, e := range files {
		if strings.HasSuffix(e.Name(), ".new") { // the server was killed
			continue
		}
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return b, err
		}
		key, o, err := readHeader(f)
		f.Close()
		if err != nil {
			return b, fmt.Errorf("s3test: %s: %w", e.Name(), err)
		}
		o.file = f.Name()
		b.objects[key] = o
	}
	return b, nil
}

func (b *bucket) path(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(b.dir, hex.EncodeToString(sum[:]))
}

type header struct {
	Key    string
	Object Object
}

func readHeader(r io.Reader) (string, Object, error) {
	var h header
	err := json.NewDecoder(io.LimitReader(r, headerLen)).Decode(&h)
	return h.Key, h.Object, err
}

func (b *bucket) put(key string, o Object) error {
	if b.dir != "" {
		head, err := json.Marshal(header{key, o})
		if err != nil {
			return err
		}
		if len(head) > headerLen {
			return fmt.Errorf("key of %d bytes", len(key))
		}
		head = append(head, make([]byte, headerLen-len(head))...)
		path := b.path(key)
		if err := os.WriteFile(path+".new", append(head, o.data...), 0o600); err != nil {
			return err
		}
		if err := os.Rename(path+".new", path); err != nil {
			return err
		}
		o.data, o.file = nil, path
	}
	b.objects[key] = o
	return nil
}

func (b *bucket) get(key string) (Object, bool) {
	o, ok := b.objects[key]
	return o, ok
}

func (b *bucket) delete(key string) error {
	delete(b.objects, key)
	if b.dir == "" {
		return nil
	}
	if err := os.Remove(b.path(key)); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (b *bucket) keys(prefix, after string) (keys []string) {
	for k := range b.objects {
		if strings.HasPrefix(k, prefix) && k > after {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// Put stores an object without a request.
func (s *Server) Put(key string, data []byte) Object {
	s.mu.Lock()
	now := s.Now()
	s.mu.Unlock()
	o := newObject(slices.Clone(data), now)
	s.PutObject(key, o)
	return o
}

// PutObject stores an object that Put or Get has returned, also after a change of
// its ETag or time.
func (s *Server) PutObject(key string, o Object) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.objects.put(key, o); err != nil {
		s.t.Errorf("s3test: put %s: %v", key, err)
	}
}

// Get returns an object and its data without a request.
func (s *Server) Get(key string) (o Object, data []byte, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o, ok = s.objects.get(key); !ok {
		return o, nil, false
	}
	c, err := o.open()
	if err == nil {
		data, err = c.read(0, o.Size)
	}
	if err != nil {
		s.t.Errorf("s3test: get %s: %v", key, err)
	}
	o.data, o.file = data, "" // for PutObject
	return o, slices.Clone(data), true
}

// Delete removes an object, if it is there, without a request.
func (s *Server) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.objects.delete(key); err != nil {
		s.t.Errorf("s3test: delete %s: %v", key, err)
	}
}

// Keys returns the keys that begin with prefix, in order.
func (s *Server) Keys(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects.keys(prefix, "")
}

// unchunk reads the format aws-chunked.
func unchunk(r io.Reader, want int) ([]byte, error) {
	br := bufio.NewReader(r)
	out := make([]byte, 0, want)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")
		var n int
		if _, err := fmt.Sscanf(size, "%x", &n); err != nil {
			return nil, err
		}
		if n < 0 || n > want-len(out) {
			return nil, io.ErrUnexpectedEOF
		}
		chunk := make([]byte, n+2) // with CR and LF
		if _, err := io.ReadFull(br, chunk); err != nil {
			return nil, err
		}
		if n == 0 {
			break
		}
		out = append(out, chunk[:n]...)
	}
	if len(out) != want {
		return nil, io.ErrUnexpectedEOF
	}
	return out, nil
}
