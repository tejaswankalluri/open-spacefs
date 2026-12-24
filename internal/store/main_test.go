//go:build !integration

package store

import (
	"os"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// TestMain shortens minio-go's backoff; the fake-server tests care about the
// attempts, not the waiting. Integration builds talk to a real store and keep
// the real backoff.
func TestMain(m *testing.M) {
	minio.DefaultRetryUnit, minio.DefaultRetryCap = 2*time.Millisecond, 10*time.Millisecond
	os.Exit(m.Run())
}
