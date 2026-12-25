//go:build !linux && !darwin

package nsdb

import (
	"errors"
	"os"
)

func lockFile(string) (*os.File, error) {
	return nil, errors.New("nsdb: not supported on this platform")
}
