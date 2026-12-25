package pipeline

import (
	"context"
	"time"

	"github.com/tejaswankalluri/open-spacefs/proto"
)

// A block belongs to every file that has its content, also to one that is only being
// uploaded. Until its manifest is stored, nothing in the bucket says so. Therefore whoever
// counts on a block claims it, before the look whether the bucket has it:
//
//   - A commit claims all blocks that it takes from the session or uploads, until the
//     manifest is stored. Those that it takes from the stored version belong to that.
//   - A session claims the blocks that were uploaded ahead of the commit, until their
//     bytes change or it is closed.
//
// The GC passes over a claimed block. If no stored version has it when the last claim
// ends, it gets back on the GC's list then. A claim that never ends costs a block until
// the next mount, and nobody waits for it. For other machines see BlockAge.

type blockID struct{ space, key string }

// claimed is what the GC knows about a block with claims.
type claimed struct {
	users int
	// loose says that the GC has to look at the block when the last claim ends: no
	// stored version has it as far as we know, or the GC has passed over it.
	loose bool
}

// Claim keeps the GC away from one block.
type Claim struct {
	gc *GC // nil if there is none
	id blockID
	// uploaded is when the upload began, by the wall clock.
	uploaded time.Time
}

// Key returns the content key of the block.
func (c *Claim) Key() string { return c.id.key }

// claim waits if the block is being deleted at the moment. Who gets the claim may count on
// the block only after a look or an upload that comes later.
func (g *GC) claim(ctx context.Context, space, key string) (*Claim, error) {
	c := &Claim{gc: g, id: blockID{space, key}}
	if g == nil {
		return c, nil
	}
	for {
		g.mu.Lock()
		if g.deleting == nil || g.current != c.id {
			e := g.claims[c.id]
			if e == nil {
				e = &claimed{loose: true}
				g.claims[c.id] = e
			}
			e.users++
			if g.current == c.id {
				g.taken = true
			}
			g.mu.Unlock()
			return c, nil
		}
		deleted := g.deleting
		g.mu.Unlock()
		select {
		case <-deleted:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// again returns a second claim. The first one must not have ended.
func (c *Claim) again() *Claim {
	if c.gc != nil {
		c.gc.mu.Lock()
		defer c.gc.mu.Unlock()
		c.gc.claims[c.id].users++
	}
	return &Claim{gc: c.gc, id: c.id, uploaded: c.uploaded}
}

// Release ends the claim. It may be nil.
func (c *Claim) Release() {
	if c == nil || c.gc == nil {
		return
	}
	g := c.gc
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.claims[c.id]
	if e.users--; e.users > 0 {
		return
	}
	delete(g.claims, c.id)
	if e.loose && g.refs != nil { // without refs nobody knows whether a file has it
		g.enqueueLocked(c.id.space, []string{c.id.key}, g.grace)
	}
}

// claimSet has the claims of a commit, by key.
type claimSet map[string]*Claim

func (s claimSet) add(c *Claim) {
	if old := s[c.id.key]; old != nil {
		if old.uploaded.Before(c.uploaded) {
			old.uploaded = c.uploaded
		}
		c.Release()
		return
	}
	s[c.id.key] = c
}

func (s claimSet) release() {
	for _, c := range s {
		c.Release()
	}
}

// maybeStored must be called after each try to store a manifest, whatever came of it,
// while its blocks are claimed. The list that the GC works from may be from before.
func (g *GC) maybeStored(man *proto.Manifest) {
	if g != nil && g.list != nil {
		g.list.add(man)
	}
}

// stored says that the bucket has this version. Its blocks get on the GC's list when a
// later version drops them.
func (g *GC) stored(man *proto.Manifest) {
	g.maybeStored(man)
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, b := range man.Blocks {
		if e := g.claims[blockID{man.Space, b.Key}]; e != nil {
			e.loose = false
		}
	}
}
