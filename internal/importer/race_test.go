//go:build race

package importer

// The race detector makes the tests about ten times slower. They then try only
// some of the moments and seeds.
const raceEnabled = true
