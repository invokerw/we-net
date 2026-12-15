package protocol

import (
	"context"
	"errors"
	"math"
	"unsafe"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

var errInvalidSeq = errors.New("protocol: invalid sequence number")

type sendEntry struct {
	seq                 uint64 // fixed when this message is numbered
	payload             []byte
	body                wire.DataBody
	prepared, preparing bool
	plain, stored       int
	refs                int // one ring slot plus any writer using its storage
}

// sendBuffer owns the history (floor, last] and the send window. Engine.mu
// protects all buffer operations, including writers pinning entries across I/O.
type sendBuffer struct {
	ring                           []*sendEntry
	budget                         *Budget
	maxMessages, maxBytes, history int
	windowMessages, windowBytes    int
	last, tried, ack, floor        uint64
	bytes, inflightBytes           int
	entries                        int // includes entries pinned by retiring writers
	changed, ackChanged            notification
}

func newSendBuffer(l session.Limits, budget *Budget) sendBuffer {
	return sendBuffer{
		ring: make([]*sendEntry, max(l.SendMessages, l.ReplayMessages)), budget: budget,
		maxMessages: l.SendMessages, maxBytes: l.SendBytes, history: l.ReplayMessages,
		windowMessages: l.InflightMessages, windowBytes: l.InflightBytes,
	}
}

func (tx *sendBuffer) slot(seq uint64) uint64       { return (seq - 1) % uint64(len(tx.ring)) }
func (tx *sendBuffer) lookup(seq uint64) *sendEntry { return tx.ring[tx.slot(seq)] }

func (tx *sendBuffer) discard() {
	for _, item := range tx.ring {
		if item != nil {
			tx.releaseEntry(item)
		}
	}
	tx.ring, tx.inflightBytes = nil, 0
}

func (tx *sendBuffer) releaseBytes(n int) {
	tx.bytes -= n
	tx.budget.release(n)
	if n > 0 {
		tx.changed.wake()
	}
}

// dropRef returns the byte credit released by the last owner. A replacement
// reserves its net cost in the global budget before changing any ring slots.
func (tx *sendBuffer) dropRef(item *sendEntry) int {
	item.refs--
	if item.refs != 0 {
		return 0
	}
	tx.entries--
	tx.bytes -= item.stored
	return item.stored
}

func (tx *sendBuffer) releaseEntry(item *sendEntry) {
	tx.budget.release(tx.dropRef(item))
	// Even a still-cached entry may now be reclaimable by a waiting Send.
	tx.changed.wake()
}

// The ordinary rolling history covers (historyFloor(last), last].
func (tx *sendBuffer) historyFloor(last uint64) uint64 {
	return last - min(last, uint64(tx.history))
}

func (tx *sendBuffer) discardThrough(end uint64) int {
	freed := 0
	for tx.floor < end {
		tx.floor++
		slot := tx.slot(tx.floor)
		item := tx.ring[slot]
		tx.ring[slot] = nil
		if tx.floor > tx.ack && tx.floor <= tx.tried {
			tx.inflightBytes -= item.plain
		}
		freed += tx.dropRef(item)
	}
	return freed
}

func (tx *sendBuffer) acknowledge(ack uint64) {
	if ack <= tx.ack {
		return
	}
	for seq := max(tx.ack, tx.floor); seq < ack; {
		seq++
		tx.inflightBytes -= tx.lookup(seq).plain
	}
	tx.ack = ack
	tx.ackChanged.wake()
	tx.budget.release(tx.discardThrough(min(ack, tx.historyFloor(tx.last))))
	tx.changed.wake()
}

// appendBatch holds the engine lock. When rolling, a large batch can itself
// wrap the history. Only its surviving suffix needs physical storage.
func (tx *sendBuffer) appendBatch(msgs [][]byte, total int, rolling bool) (bool, <-chan struct{}) {
	if !rolling && tx.last-max(tx.floor, tx.ack) > uint64(tx.maxMessages-len(msgs)) {
		return false, nil
	}
	floor := tx.historyFloor(tx.last + uint64(len(msgs)))
	if !rolling {
		floor = min(floor, tx.ack)
	}
	oldEnd := min(floor, tx.last)
	skip := int(floor - oldEnd)
	for _, m := range msgs[:skip] {
		total -= len(m)
	}
	credit := 0
	for seq := tx.floor; seq < oldEnd; {
		seq++
		if item := tx.lookup(seq); item.refs == 1 {
			credit += item.stored
		}
	}
	delta := total - credit
	if delta > tx.maxBytes-tx.bytes {
		return false, nil
	}
	if ok, changed := tx.budget.check(delta, true); !ok {
		return false, changed
	}
	tx.discardThrough(oldEnd) // credit already applied atomically above
	tx.floor += uint64(skip)
	tx.last += uint64(skip)
	for _, m := range msgs[skip:] {
		n := len(m)
		owned := make([]byte, n)
		copy(owned, m)
		tx.last++
		tx.ring[tx.slot(tx.last)] = &sendEntry{seq: tx.last, payload: owned, plain: n, stored: n, refs: 1}
	}
	tx.entries += len(msgs) - skip
	tx.bytes += total
	tx.changed.wake() // the newly replaceable prefix can unblock a different batch
	return true, nil
}

func (tx *sendBuffer) markTried(item *sendEntry) {
	if item.seq > tx.tried {
		tx.tried = item.seq
		tx.inflightBytes += item.plain
	}
}

func (tx *sendBuffer) held() int64 {
	slots := int64(cap(tx.ring)) * int64(unsafe.Sizeof((*sendEntry)(nil)))
	return slots + int64(tx.entries)*int64(unsafe.Sizeof(sendEntry{})) + int64(tx.bytes)
}

func (e *Engine) Send(ctx context.Context, payload []byte) (uint64, error) {
	seq, _, err := e.Enqueue(ctx, [][]byte{payload}, true)
	return seq, err
}

func (e *Engine) TrySend(payload []byte) (uint64, error) {
	seq, _, err := e.Enqueue(context.Background(), [][]byte{payload}, false)
	return seq, err
}

func (e *Engine) SendBatch(ctx context.Context, msgs [][]byte) (uint64, error) {
	seq, _, err := e.Enqueue(ctx, msgs, true)
	return seq, err
}

// Enqueue reports offline growth in the same critical section as admission.
// A server handle must reconcile that growth before returning to the caller.
func (e *Engine) Enqueue(ctx context.Context, msgs [][]byte, wait bool) (first uint64, offline bool, err error) {
	if len(msgs) == 0 {
		return 0, false, nil
	}
	if len(msgs) > e.tx.maxMessages {
		return 0, false, session.ErrTooLarge
	}
	total := 0
	for _, payload := range msgs {
		n := len(payload)
		if n > e.codec.PeerMaxPlain() || n > e.tx.maxBytes-total {
			return 0, false, session.ErrTooLarge
		}
		total += n
	}
	if !e.tx.budget.fits(total) {
		return 0, false, session.ErrTooLarge
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if e.state == session.StateClosed {
			return 0, false, e.reason
		}
		if e.drainReason != 0 {
			return 0, false, e.drainReason
		}
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if uint64(len(msgs)) > math.MaxUint64-e.tx.last {
			return 0, false, errInvalidSeq
		}
		rolling := e.state == session.StateDetached && !e.pinSendQueue()
		ok, global := e.tx.appendBatch(msgs, total, rolling)
		if ok {
			break
		}
		// The writer cannot drain new sends until the replay handler returns.
		if !wait || e.state == session.StateRecovering || (e.state == session.StateDetached && !rolling) {
			return 0, false, session.ErrWouldBlock
		}
		local := e.tx.changed.watch()
		e.mu.Unlock()
		select {
		case <-local:
		case <-global:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	offline = !e.lifecycle.offline.IsZero()
	if offline {
		e.storageChanged()
	}
	if e.active != nil {
		wake(e.active.writer)
	}
	return e.tx.last - uint64(len(msgs)) + 1, offline, nil
}

func (e *Engine) WaitAck(ctx context.Context, seq uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if seq == 0 || seq > e.tx.last {
		return errInvalidSeq
	}
	for seq > e.tx.ack {
		if e.state == session.StateClosed {
			return e.reason
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ch := e.tx.ackChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	return nil
}

func (tx *sendBuffer) nextSequence(sent uint64) uint64 {
	if sent < tx.tried {
		return sent + 1
	}
	if tx.tried == tx.last || tx.tried-tx.ack >= uint64(tx.windowMessages) {
		return 0
	}
	seq := tx.tried + 1
	if tx.lookup(seq).plain > tx.windowBytes-tx.inflightBytes {
		return 0
	}
	return seq
}
