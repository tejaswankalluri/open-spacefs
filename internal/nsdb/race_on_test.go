//go:build race

package nsdb

// raceOn shrinks the tests: SQLite in Go is about 20 times slower with -race.
const raceOn = true
