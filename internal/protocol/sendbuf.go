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

// The ordinary rolling history covers (historyFloor(last), last].
func (e *Engine) historyFloor(last uint64) uint64 {
	return last - min(last, uint64(e.limits.ReplayMessages))
}

// Sends held behind replay can exceed the history depth. Keep the bounded
// send queue intact across retries until the peer admits the released tail.
func (e *Engine) pinSendQueue() bool {
	return e.replayPending || e.txAck < e.deferredLast
}

func (e *Engine) resumeFloor() uint64 {
	if e.pinSendQueue() {
		return e.txFloor
	}
	return e.historyFloor(e.txLast)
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
	e.ackChanged.wake()
	e.sendBudget.release(e.discardThrough(min(ack, e.historyFloor(e.txLast))))
	e.sendChanged.wake()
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
	if len(msgs) > e.limits.SendMessages {
		return 0, session.ErrTooLarge
	}
	total := 0
	for _, payload := range msgs {
		n := len(payload)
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
		if e.drainReason != 0 {
			return 0, e.drainReason
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if uint64(len(msgs)) > math.MaxUint64-e.txLast {
			return 0, errInvalidSeq
		}
		var ok bool
		var global <-chan struct{}
		rolling := e.state == session.StateDetached && !e.pinSendQueue()
		if rolling || e.txLast-max(e.txFloor, e.txAck) <= uint64(e.limits.SendMessages-len(msgs)) {
			ok, global = e.appendBatch(msgs, total, rolling)
		}
		if ok {
			break
		}
		// The writer cannot drain new sends until the replay handler returns.
		if !wait || e.state == session.StateRecovering || (e.state == session.StateDetached && !rolling) {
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

// appendBatch holds the engine lock. When rolling, a large batch can itself
// wrap the history. Only its surviving suffix needs physical storage.
func (e *Engine) appendBatch(msgs [][]byte, total int, rolling bool) (bool, <-chan struct{}) {
	floor := e.historyFloor(e.txLast + uint64(len(msgs)))
	if !rolling {
		floor = min(floor, e.txAck)
	}
	oldEnd := min(floor, e.txLast)
	skip := int(floor - oldEnd)
	for _, m := range msgs[:skip] {
		total -= len(m)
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
		n := len(m)
		owned := make([]byte, n)
		copy(owned, m)
		e.txLast++
		e.tx[e.txSlot(e.txLast)] = &sendEntry{seq: e.txLast, payload: owned, plain: n, stored: n, refs: 1}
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
		return errInvalidSeq
	}
	for seq > e.txAck {
		if e.state == session.StateClosed {
			return e.reason
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ch := e.ackChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	return nil
}
