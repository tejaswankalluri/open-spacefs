package metalog

import "sync"

// keepNumbers is how many of the numbers that were handed out last a Log knows at
// least. It knows twice as many at most, which takes 18 MiB. More than that are only
// waiting if a drive was offline for long, and then the oldest ones are looked up.
const keepNumbers = 1 << 18

// numbers are the inode numbers that a Log has handed out and that nobody has used.
//
// When a number is made it is free, because it is random. The state sees every
// segment from then on. So if it does not know the number, nobody has used it, and
// there is nothing to look up. This ends as soon as a segment uses the number: the
// state may forget the inode again. It ends for all numbers when the state jumps to a
// checkpoint, as it then lacks what the segments before that did.
//
// Forgetting a number too early costs a lookup and nothing else. Numbers that are
// never used, like those of files that were deleted before their upload, go away in
// this way.
type numbers struct {
	keep int

	mu           sync.Mutex
	newer, older map[uint64]struct{}
	n            int // handed out since newer was begun
}

func (g *numbers) add(ino uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.n >= g.keep {
		g.newer, g.older, g.n = nil, g.newer, 0
	}
	set(&g.newer, ino, struct{}{})
	g.n++
}

func (g *numbers) has(ino uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.newer[ino]
	if !ok {
		_, ok = g.older[ino]
	}
	return ok
}

// used forgets the numbers that s uses. The state must have s already.
func (g *numbers) used(s *Segment) {
	g.mu.Lock()
	defer g.mu.Unlock()
	drop := func(ino uint64) {
		delete(g.newer, ino)
		delete(g.older, ino)
	}
	for i := range s.Txns {
		for _, r := range s.Txns[i].Records {
			switch r := r.(type) {
			case *CreateRecord:
				drop(r.Inode.Ino)
			case *AliasRecord:
				drop(r.Ino)
			}
		}
	}
}

func (g *numbers) clear() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.newer, g.older, g.n = nil, nil, 0
}

// NewIno returns a random number for an inode that is about to be made with Create.
// The Log knows that nobody else has it. So a partly loaded state need not look it
// up, as it has to do with all other numbers that it does not know: those from an
// earlier process or another Log, and those from the function NewIno.
func (l *Log) NewIno() uint64 {
	ino := NewIno()
	l.given.add(ino)
	return ino
}
