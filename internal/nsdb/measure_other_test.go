//go:build !linux

package nsdb

import (
	"errors"
	"time"
)

func dropCache(string) error { return errors.New("not implemented") }

func cpuTime() time.Duration { return 0 }
