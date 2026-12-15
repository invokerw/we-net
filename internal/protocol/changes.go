package protocol

import "sync"

// Changes coalesces state and storage updates. Producers can mark a change
// under Engine.mu without calling the consumer or waiting for a snapshot.
type Changes struct {
	mu      sync.Mutex
	pending map[*Engine]struct{}
	wake    chan struct{}
}

func NewChanges() *Changes { return &Changes{wake: make(chan struct{}, 1)} }

func (c *Changes) mark(e *Engine) {
	c.mu.Lock()
	if c.pending == nil {
		c.pending = make(map[*Engine]struct{})
	}
	c.pending[e] = struct{}{}
	c.mu.Unlock()
	wake(c.wake)
}

func (c *Changes) Wake() <-chan struct{} { return c.wake }

// Take transfers the current set. Read Engine.Status only after this returns.
func (c *Changes) Take() map[*Engine]struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	pending := c.pending
	c.pending = nil
	return pending
}

// Forget drops the final mark when an engine is explicitly evicted.
func (c *Changes) Forget(e *Engine) {
	c.mu.Lock()
	delete(c.pending, e)
	c.mu.Unlock()
}
