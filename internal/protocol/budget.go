package protocol

import "sync"

// notification is a broadcast for the waiters that observed one state of a
// queue or budget. The owner's mutex protects both the predicate and channel.
type notification chan struct{}

func (n *notification) watch() <-chan struct{} {
	if *n == nil {
		*n = make(chan struct{})
	}
	return *n
}

func (n *notification) wake() {
	if *n != nil {
		close(*n)
		*n = nil
	}
}

// Budget bounds payload storage across engines. Use separate instances for
// sending and receiving. A nil budget leaves only the per-session limits.
type Budget struct {
	mu          sync.Mutex
	limit, used int
	changed     notification
}

func NewBudget(bytes int) *Budget { return &Budget{limit: bytes} }

func (b *Budget) fits(n int) bool { return b == nil || n <= b.limit }

// check either reserves n bytes or probes the high watermark. On failure it
// subscribes under the same lock, so even a release by another engine wakes us.
func (b *Budget) check(n int, reserve bool) (bool, <-chan struct{}) {
	if b == nil {
		return true, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.limit-b.used {
		return false, b.changed.watch()
	}
	if reserve {
		b.used += n
		if n < 0 { // an atomic replacement returned more storage than it took
			b.changed.wake()
		}
	}
	return true, nil
}

func (b *Budget) release(n int) {
	if n == 0 || b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= n
	b.changed.wake()
}

// Used includes entries still pinned by a retiring writer.
func (b *Budget) Used() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return uint64(b.used)
}
