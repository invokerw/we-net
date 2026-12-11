package protocol

import (
	"context"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

func (e *Engine) recvSlot(seq uint64) uint64 { return (seq - 1) % uint64(len(e.recv)) }

func (e *Engine) recvFlags() byte {
	if e.paused {
		return wire.Paused
	}
	return 0
}

func (b *activeBinding) advertise() {
	b.ackNow = true
	wake(b.writer)
}

func (e *Engine) receive(b *activeBinding, m wire.Received, now time.Time) bool {
	if m.Seq <= e.rx {
		e.stats.Duplicates++
		b.advertise()
		return true
	}
	if e.paused {
		b.advertise()
		return false
	}
	// The low watermark leaves space for one maxPlain record whenever open.
	n := cap(m.Payload)
	if n > e.limits.ReceiveBytes-e.recvBytes || e.queued == len(e.recv) {
		e.paused = true
	} else if ok, _ := e.recvBudget.check(n, true); !ok {
		e.paused = true
	}
	if e.paused {
		b.advertise()
		wake(b.timer)
		return false
	}
	e.recv[e.recvSlot(m.Seq)] = m
	e.rx = m.Seq
	e.queued++
	e.recvBytes += n
	e.recvChanged.wake()
	e.paused = e.limits.ReceiveBytes-e.recvBytes < e.limits.MaxPlain || e.queued == len(e.recv)
	if e.paused || e.rx-b.advertised >= ackEvery {
		b.advertise()
	} else if b.ackBy.IsZero() {
		b.ackBy = now.Add(ackDelay)
		wake(b.timer)
	}
	return true
}

// resumeReceive returns the global notification only when it is the remaining
// constraint. A local dequeue wakes the timer to install this subscription.
func (e *Engine) resumeReceive(b *activeBinding) <-chan struct{} {
	if !e.paused {
		return nil
	}
	bytes, slots := e.limits.ReceiveBytes, e.limits.ReceiveMessages
	if bytes-e.recvBytes < max(e.limits.MaxPlain, bytes-bytes/2) || slots-e.queued < slots-slots/2 {
		return nil
	}
	if ok, changed := e.recvBudget.check(e.limits.MaxPlain, false); !ok {
		return changed
	}
	e.paused = false
	e.recvChanged.wake()
	if b != nil {
		b.advertise()
	}
	return nil
}

func (e *Engine) Recv(ctx context.Context) (wire.Received, error) {
	var dst [1]wire.Received
	_, err := e.RecvBatch(ctx, dst[:])
	return dst[0], err
}

func (e *Engine) RecvBatch(ctx context.Context, dst []wire.Received) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if e.queued != 0 {
			break
		}
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		ch := e.recvChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	n := min(len(dst), e.queued)
	released := 0
	for i := range n {
		slot := e.recvSlot(e.rx - uint64(e.queued) + 1)
		// Decode gave the queue sole ownership. Transfer the payload to the consumer.
		dst[i] = e.recv[slot]
		released += cap(dst[i].Payload)
		e.recv[slot] = wire.Received{}
		e.queued--
	}
	e.recvBytes -= released
	e.storageChanged()
	e.recvBudget.release(released)
	if e.state == session.StateClosed {
		if e.queued == 0 {
			e.recv = nil
		}
	} else if e.paused {
		e.resumeReceive(e.active)
		if e.active != nil {
			wake(e.active.timer)
		}
	}
	return n, nil
}

// ReleaseReceived gives up the receive queue when its dispatcher exits or
// when an initial login ends before it publishes a dispatcher.
func (e *Engine) ReleaseReceived() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.discardReceived()
}

func (e *Engine) discardReceived() {
	e.recvBudget.release(e.recvBytes)
	e.recv, e.recvBytes, e.queued = nil, 0, 0
}
