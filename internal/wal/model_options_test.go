package wal

import "math/rand/v2"

func modelOptions(rng *rand.Rand) Options {
	o := Options{SegmentSize: 1024, MaxBytes: 1 << 20}
	switch rng.IntN(4) {
	case 0:
		o.MaxBytes = 4096
	case 1:
		o.MaxRecords = 5
	case 2:
		o.flushEvery = 300 // syncs in the background all the time
	}
	return o
}
