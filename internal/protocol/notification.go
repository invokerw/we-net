package protocol

// notification is a broadcast for the waiters that observed one state of a
// queue. The owner's mutex protects both the predicate and channel.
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
