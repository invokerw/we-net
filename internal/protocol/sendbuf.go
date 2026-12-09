package protocol

import (
	"context"
	"math"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type sendEntry struct {
	seq                 uint64 // fixed when this message is numbered
	msg                 session.Message
	body                wire.DataBody
	prepared, preparing bool
	plain, stored       int
	refs                int // one ring slot plus any writer using its storage
}

func (e *Engine) txSlot(seq uint64) uint64 { return (seq - 1) % uint64(len(e.tx)) }

func (e *Engine) releaseBytes(n int) {
	e.sendBytes -= n
	e.sendBudget.release(n)
	if n > 0 {
		e.sendChanged.wake()
		e.storageChanged()
	}
}

// dropRef returns the byte credit released by the last owner. A replacement
// reserves its net cost in the global budget before changing any ring slots.
func (e *Engine) dropRef(item *sendEntry) int {
	item.refs--
	if item.refs != 0 {
		return 0
	}
	e.entries--
	e.sendBytes -= item.stored
	return item.stored
}

func (e *Engine) releaseEntry(item *sendEntry) {
	e.sendBudget.release(e.dropRef(item))
	// Even a still-cached entry may now be reclaimable by a waiting Send.
	e.sendChanged.wake()
	e.storageChanged()
}

// The replayable interval is (historyFloor(last), last]. During active I/O
// the same ring can additionally own older entries for delivery and flow control.
func (e *Engine) historyFloor(last uint64) uint64 {
	return last - min(last, uint64(e.limits.ReplayMessages))
}

func (e *Engine) discardThrough(end uint64) int {
	freed := 0
	for e.txFloor < end {
		e.txFloor++
		slot := e.txSlot(e.txFloor)
		item := e.tx[slot]
		e.tx[slot] = nil
		if e.txFloor > e.txAck && e.txFloor <= e.txTried {
			e.inflightBytes -= item.plain
		}
		freed += e.dropRef(item)
	}
	return freed
}

func (e *Engine) acknowledge(ack uint64) {
	if ack <= e.txAck {
		return
	}
	for seq := max(e.txAck, e.txFloor); seq < ack; {
		seq++
		e.inflightBytes -= e.tx[e.txSlot(seq)].plain
	}
	e.txAck = ack
	e.sendBudget.release(e.discardThrough(min(ack, e.historyFloor(e.txLast))))
	e.sendChanged.wake()
}

func (e *Engine) Send(ctx context.Context, msg session.Message) (uint64, error) {
	return e.enqueue(ctx, []session.Message{msg}, true)
}
func (e *Engine) TrySend(msg session.Message) (uint64, error) {
	return e.enqueue(context.Background(), []session.Message{msg}, false)
}
func (e *Engine) SendBatch(ctx context.Context, msgs []session.Message) (uint64, error) {
	return e.enqueue(ctx, msgs, true)
}

func (e *Engine) enqueue(ctx context.Context, msgs []session.Message, wait bool) (uint64, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	if len(msgs) > e.limits.SendMessages {
		return 0, session.ErrTooLarge
	}
	total := 0
	for _, m := range msgs {
		if m.ID == 0 {
			return 0, session.ErrInvalidMessage
		}
		n := len(m.Payload)
		if n > e.codec.PeerMaxPlain() || n > e.limits.SendBytes-total {
			return 0, session.ErrTooLarge
		}
		total += n
	}
	if !e.sendBudget.fits(total) {
		return 0, session.ErrTooLarge
	}

	e.mu.Lock()
	var checkOffline func()
	defer func() {
		e.mu.Unlock()
		if checkOffline != nil {
			checkOffline()
		}
	}()
	for {
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		if e.draining {
			return 0, session.Shutdown
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if uint64(len(msgs)) > math.MaxUint64-e.txLast {
			return 0, session.ErrInvalidSeq
		}
		var ok bool
		var global <-chan struct{}
		if e.state == session.StateDetached || e.txLast-max(e.txFloor, e.txAck) <= uint64(e.limits.SendMessages-len(msgs)) {
			ok, global = e.appendBatch(msgs, total)
		}
		if ok {
			break
		}
		if !wait {
			return 0, session.ErrWouldBlock
		}
		local := e.sendChanged.watch()
		e.mu.Unlock()
		select {
		case <-local:
		case <-global:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	if !e.lifecycle.offline.IsZero() {
		e.storageChanged()
		checkOffline = e.lifecycle.checkOffline
	}
	if e.active != nil {
		wake(e.active.writer)
	}
	return e.txLast - uint64(len(msgs)) + 1, nil
}

// appendBatch holds the engine lock. On a detached session a large batch can
// itself wrap the history. Only its surviving suffix needs physical storage.
func (e *Engine) appendBatch(msgs []session.Message, total int) (bool, <-chan struct{}) {
	floor := e.historyFloor(e.txLast + uint64(len(msgs)))
	if e.state != session.StateDetached {
		floor = min(floor, e.txAck)
	}
	oldEnd := min(floor, e.txLast)
	skip := int(floor - oldEnd)
	for _, m := range msgs[:skip] {
		total -= len(m.Payload)
	}
	credit := 0
	for seq := e.txFloor; seq < oldEnd; {
		seq++
		if item := e.tx[e.txSlot(seq)]; item.refs == 1 {
			credit += item.stored
		}
	}
	delta := total - credit
	if delta > e.limits.SendBytes-e.sendBytes {
		return false, nil
	}
	if ok, changed := e.sendBudget.check(delta, true); !ok {
		return false, changed
	}
	e.discardThrough(oldEnd) // credit already applied atomically above
	e.txFloor += uint64(skip)
	e.txLast += uint64(skip)
	for _, m := range msgs[skip:] {
		n := len(m.Payload)
		owned := make([]byte, n)
		copy(owned, m.Payload)
		m.Payload = owned
		e.txLast++
		e.tx[e.txSlot(e.txLast)] = &sendEntry{seq: e.txLast, msg: m, plain: n, stored: n, refs: 1}
	}
	e.entries += len(msgs) - skip
	e.sendBytes += total
	e.sendChanged.wake() // the newly replaceable prefix can unblock a different batch
	return true, nil
}

func (e *Engine) WaitAck(ctx context.Context, seq uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if seq == 0 || seq > e.txLast {
		return session.ErrInvalidSeq
	}
	for seq > e.txAck {
		if e.state == session.StateClosed {
			return e.reason
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ch := e.sendChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	return nil
}
