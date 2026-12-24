//go:build !linux && !darwin

package chunkcache

import (
	"errors"
	"os"
)

func lockDir(string) (*os.File, error) {
	return nil, errors.New("chunkcache: disk tier is not supported on this platform")
}
