//go:build !linux && !darwin

package chunkcache

import (
	"errors"
	"io"
)

func lockDir(string) (io.Closer, error) {
	return nil, errors.New("chunkcache: disk tier is not supported on this platform")
}
