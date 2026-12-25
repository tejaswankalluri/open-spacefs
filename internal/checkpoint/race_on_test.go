//go:build race

package checkpoint

// raceOn shrinks the tests: SQLite in Go is about 20 times slower with -race.
const raceOn = true
