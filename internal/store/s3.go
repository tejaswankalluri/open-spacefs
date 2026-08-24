package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

// S3 is a Backend over any S3-compatible API (R2, AWS, Wasabi, MinIO).
type S3 struct {
	client *minio.Client
	bucket string
	prefix string
}

// OpenS3 builds an S3 Backend from storage config. Credentials may be empty
// only if the endpoint supports anonymous access (uncommon; not used here).
func OpenS3(cfg config.Storage) (*S3, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, fmt.Errorf("store: endpoint and bucket are required")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("store: invalid endpoint %q", cfg.Endpoint)
	}
	secure := u.Scheme != "http"

	client, err := minio.New(u.Host, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		Secure: secure,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("store: s3 client: %w", err)
	}
	return &S3{client: client, bucket: cfg.Bucket, prefix: cfg.Prefix}, nil
}

// Key joins the configured prefix with key. Empty path elements are dropped.
func (s *S3) Key(key string) string {
	if s.prefix == "" {
		return strings.TrimPrefix(key, "/")
	}
	return s.prefix + "/" + strings.TrimPrefix(key, "/")
}

func (s *S3) Probe(ctx context.Context) error {
	ok, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("store: probe %s: %w", s.bucket, err)
	}
	if !ok {
		return fmt.Errorf("store: bucket %s does not exist", s.bucket)
	}
	return nil
}

func (s *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, s.bucket, s.Key(key), r, size,
		minio.PutObjectOptions{})
	if err != nil {
		return fmt.Errorf("store: put %s: %w", key, err)
	}
	return nil
}

func (s *S3) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	info, err := s.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	start, end, err := clampRange(key, off, length, info.Size)
	if err != nil {
		return nil, err
	}
	if start == end { // zero-length window (read exactly at EOF): no network call
		return io.NopCloser(bytes.NewReader(nil)), nil
	}

	opts := minio.GetObjectOptions{}
	switch {
	case start == 0 && end == info.Size:
		// full object — no Range header
	default:
		if err := opts.SetRange(start, end-1); err != nil {
			return nil, fmt.Errorf("store: range for %s: %w", key, err)
		}
	}

	obj, err := s.client.GetObject(ctx, s.bucket, s.Key(key), opts)
	if err != nil {
		return nil, mapErr(err, "get "+key)
	}
	// minio streams lazily; surface header/range errors now.
	if _, err := obj.Stat(); err != nil {
		obj.Close()
		return nil, mapErr(err, "get "+key)
	}
	return obj, nil
}

func (s *S3) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	st, err := s.client.StatObject(ctx, s.bucket, s.Key(key), minio.StatObjectOptions{})
	if err != nil {
		return ObjectInfo{}, mapErr(err, "stat "+key)
	}
	return ObjectInfo{
		Key:     key,
		Size:    st.Size,
		ETag:    st.ETag,
		ModTime: st.LastModified,
	}, nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	err := s.client.RemoveObject(ctx, s.bucket, s.Key(key), minio.RemoveObjectOptions{})
	if err != nil && !IsNotFound(mapErr(err, "delete "+key)) {
		return fmt.Errorf("store: delete %s: %w", key, err)
	}
	return nil
}

func (s *S3) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	full := prefix
	if s.prefix != "" {
		if full == "" {
			full = s.prefix
		} else {
			full = s.Key(prefix)
		}
	}
	var out []ObjectInfo
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{
		Prefix:    full,
		Recursive: true,
	}) {
		if obj.Err != nil {
			return nil, mapErr(obj.Err, "list "+prefix)
		}
		key := obj.Key
		if s.prefix != "" && strings.HasPrefix(key, s.prefix+"/") {
			key = strings.TrimPrefix(key, s.prefix+"/")
		} else if s.prefix != "" && key == s.prefix {
			continue
		}
		out = append(out, ObjectInfo{Key: key, Size: obj.Size, ETag: obj.ETag, ModTime: obj.LastModified})
	}
	return out, nil
}

func (s *S3) Close() error { return nil }

func mapErr(err error, what string) error {
	if err == nil {
		return nil
	}
	var resp minio.ErrorResponse
	if errors.As(err, &resp) {
		switch resp.Code {
		case "NoSuchKey", "NoSuchObject":
			return fmt.Errorf("%w: %s", ErrNotFound, what)
		case "InvalidRange":
			return fmt.Errorf("%w: %s", ErrOutOfRange, what)
		}
		return fmt.Errorf("store: %s: %s (%s): %w", what, resp.Code, resp.Message, err)
	}
	return fmt.Errorf("store: %s: %w", what, err)
}
