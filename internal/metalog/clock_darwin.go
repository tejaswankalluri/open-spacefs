package metalog

import "golang.org/x/sys/unix"

// On macOS this clock keeps running while the machine sleeps.
const sleepClock = unix.CLOCK_MONOTONIC
