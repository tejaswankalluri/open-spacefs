package metalog

import "time"

// stamp is a moment on every clock that may notice time passing. Go's monotonic
// clock stops while a Linux machine sleeps, and the wall clock can be set back,
// so neither alone can say how old something is.
type stamp struct {
	wall time.Time     // with Go's monotonic reading
	boot time.Duration // includes sleep; 0 where the system has no such clock
}

func now() stamp { return stamp{time.Now(), bootTime()} }

// since returns the longest time any clock saw pass between from and s. ok is
// false if the wall clock went backwards, so that nothing is certain.
func (s stamp) since(from stamp) (d time.Duration, ok bool) {
	wall := s.wall.Round(0).Sub(from.wall.Round(0))
	return max(s.wall.Sub(from.wall), wall, s.boot-from.boot), wall > -time.Minute
}
