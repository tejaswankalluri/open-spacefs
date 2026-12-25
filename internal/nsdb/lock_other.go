//go:build !linux && !darwin

package nsdb

import (
	"errors"
	"io"
)

func lockFile(string) (io.Closer, error) {
	return nil, errors.New("nsdb: not supported on this platform")
}
