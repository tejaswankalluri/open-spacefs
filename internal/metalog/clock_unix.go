//go:build linux || darwin

package metalog

import (
	"time"

	"golang.org/x/sys/unix"
)

func bootTime() time.Duration {
	var ts unix.Timespec
	if unix.ClockGettime(sleepClock, &ts) != nil {
		return 0
	}
	return time.Duration(ts.Nano())
}
