//go:build !linux && !darwin

package metalog

import "time"

func bootTime() time.Duration { return 0 }
