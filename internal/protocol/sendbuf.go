package protocol

import (
	"context"
	"errors"
	"math"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

var errInvalidSeq = errors.New("protocol: invalid sequence number")

type sendEntry struct {
	seq                 uint64 // fixed when this message is numbered
	payload             []byte
	body                wire.DataBody
	prepared, preparing bool
	stored              int
	refs                int // one ring slot plus any writer using its storage
}

// The two rings are disjoint. Pending contains (tried, last], replay holds
// (floor, tried]. Eviction can advance floor beyond ack without confirming DATA.
type sendBuffer struct {
	pending, replay         []*sendEntry
	last, tried, ack, floor uint64
	bytes                   uint64 // includes payloads pinned by retiring writers
	changed, ackChanged     notification
}

func newSendBuffer(l session.Limits) sendBuffer {
	history := l.ReplayMessages
	if history == 0 {
		history = l.SendMessages
	}
	return sendBuffer{
		pending: make([]*sendEntry, l.SendMessages),
		replay:  make([]*sendEntry, history),
	}
}

func (tx *sendBuffer) lookup(seq uint64) *sendEntry {
	ring := tx.pending
	if seq <= tx.tried {
		ring = tx.replay
	}
	return ring[(seq-1)%uint64(len(ring))]
}

// Transfer the ring reference before the first write. The peer may receive
// DATA and acknowledge it even when WriteData returns an error.
func (tx *sendBuffer) startWrite(item *sendEntry) {
	if tx.tried-tx.floor == uint64(len(tx.replay)) {
		tx.discardThrough(tx.floor + 1)
	}
	tx.pending[(item.seq-1)%uint64(len(tx.pending))] = nil
	tx.replay[(item.seq-1)%uint64(len(tx.replay))] = item
	tx.tried = item.seq
	tx.changed.wake()
}

func (tx *sendBuffer) discard() {
	for _, ring := range [][]*sendEntry{tx.pending, tx.replay} {
		for _, item := range ring {
			if item != nil {
				tx.releaseEntry(item)
			}
		}
	}
	tx.pending, tx.replay = nil, nil
}

func (tx *sendBuffer) releaseEntry(item *sendEntry) {
	item.refs--
	if item.refs == 0 {
		tx.bytes -= uint64(item.stored)
	}
}

func (tx *sendBuffer) discardThrough(end uint64) {
	for tx.floor < end {
		tx.floor++
		slot := (tx.floor - 1) % uint64(len(tx.replay))
		tx.releaseEntry(tx.replay[slot])
		tx.replay[slot] = nil
	}
}

func (tx *sendBuffer) acknowledge(ack uint64) {
	if ack <= tx.ack {
		return
	}
	tx.ack = ack
	tx.discardThrough(ack)
	tx.ackChanged.wake()
}

func (tx *sendBuffer) appendBatch(msgs [][]byte) bool {
	if len(msgs) > len(tx.pending)-int(tx.last-tx.tried) {
		return false
	}
	for _, m := range msgs {
		owned := make([]byte, len(m))
		copy(owned, m)
		tx.last++
		tx.pending[(tx.last-1)%uint64(len(tx.pending))] = &sendEntry{seq: tx.last, payload: owned, stored: len(m), refs: 1}
		tx.bytes += uint64(len(m))
	}
	return true
}

func (e *Engine) Send(ctx context.Context, payload []byte) (uint64, error) {
	return e.enqueue(ctx, [][]byte{payload}, true)
}

func (e *Engine) TrySend(payload []byte) (uint64, error) {
	return e.enqueue(context.Background(), [][]byte{payload}, false)
}

func (e *Engine) SendBatch(ctx context.Context, msgs [][]byte) (uint64, error) {
	return e.enqueue(ctx, msgs, true)
}

func (e *Engine) enqueue(ctx context.Context, msgs [][]byte, wait bool) (uint64, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	for _, payload := range msgs {
		if len(payload) > e.codec.MaxPlain() {
			return 0, session.ErrTooLarge
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	binding := e.active
	for {
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		if e.drainReason != 0 {
			return 0, e.drainReason
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(msgs) > len(e.tx.pending) {
			return 0, session.ErrTooLarge
		}
		if uint64(len(msgs)) > math.MaxUint64-e.tx.last {
			return 0, errInvalidSeq
		}
		// A sender that slept on the old link must not silently enqueue on
		// a replacement, even if the reconnect won the race with this wakeup.
		if binding != e.active {
			return 0, session.ErrWouldBlock
		}
		if e.tx.appendBatch(msgs) {
			break
		}
		if !wait || e.state != session.StateActive {
			return 0, session.ErrWouldBlock
		}
		local := e.tx.changed.watch()
		e.mu.Unlock()
		select {
		case <-local:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	if e.active != nil {
		wake(e.active.writer)
	}
	return e.tx.last - uint64(len(msgs)) + 1, nil
}

func (e *Engine) WaitAck(ctx context.Context, seq uint64) error {
	return e.waitAck(ctx, seq, false)
}

func (e *Engine) waitAck(ctx context.Context, seq uint64, mayYield bool) error {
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
		// A disconnect can strand a first write behind RESUME_DONE while
		// Close is already waiting for its ACK. Replay itself can proceed
		// independently of the handler, so attempted messages are safe.
		var changed <-chan struct{}
		if mayYield && seq > e.tx.tried {
			if e.state == session.StateDetached || e.state == session.StateResuming ||
				(e.state == session.StateRecovering && e.rx.handled < e.active.peerReplayEnd) {
				return session.ErrWouldBlock
			}
			changed = e.lifecycle.changed.watch()
		}
		ch := e.tx.ackChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-changed:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	return nil
}
