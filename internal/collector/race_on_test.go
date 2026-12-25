//go:build race

package collector

// raceOn shrinks the random test, which is several times slower with -race.
const raceOn = true
