package protocol

import (
	"context"
	"math"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type sendEntry struct {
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

func (e *Engine) releaseEntry(item *sendEntry) {
	item.refs--
	if item.refs == 0 {
		e.entries--
		e.releaseBytes(item.stored)
		item.msg, item.body = session.Message{}, wire.DataBody{}
	}
}

// acknowledge releases ring slots immediately. An outstanding writer keeps
// its own storage charge even if a later send already reuses the same slot.
func (e *Engine) acknowledge(ack uint64) {
	if ack <= e.txAck {
		return
	}
	for e.txAck < ack {
		e.txAck++
		slot := e.txSlot(e.txAck)
		item := e.tx[slot]
		e.tx[slot] = nil
		e.inflightBytes -= item.plain
		e.releaseEntry(item)
	}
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
		var global <-chan struct{}
		if e.txLast-e.txAck <= uint64(e.limits.SendMessages-len(msgs)) && total <= e.limits.SendBytes-e.sendBytes {
			var ok bool
			ok, global = e.sendBudget.check(total, true)
			if ok {
				break
			}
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
	first := e.txLast + 1
	for _, m := range msgs {
		n := len(m.Payload)
		owned := make([]byte, n)
		copy(owned, m.Payload)
		m.Payload = owned
		e.txLast++
		e.tx[e.txSlot(e.txLast)] = &sendEntry{msg: m, plain: n, stored: n, refs: 1}
	}
	e.entries += len(msgs)
	e.sendBytes += total
	if !e.lifecycle.offline.IsZero() {
		e.storageChanged()
		checkOffline = e.lifecycle.checkOffline
	}
	if e.active != nil {
		wake(e.active.writer)
	}
	return first, nil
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
