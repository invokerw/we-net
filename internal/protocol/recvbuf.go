package protocol

import (
	"context"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

func (e *Engine) recvSlot(seq uint64) uint64 { return (seq - 1) % uint64(len(e.recv)) }

func (e *Engine) recvFlags(b *activeBinding) byte {
	if e.paused {
		return wire.Paused
	}
	if e.rx < b.rxHigh {
		return wire.Gap
	}
	return 0
}

func (b *activeBinding) advertise() {
	b.ackNow = true
	wake(b.writer)
}

func (e *Engine) receive(b *activeBinding, m session.Received, now time.Time) {
	b.rxHigh = max(b.rxHigh, m.Seq)
	if m.Seq <= e.rx {
		e.stats.Duplicates++
	}
	if e.paused || m.Seq <= e.rx || m.Seq != e.rx+1 {
		b.advertise()
		return
	}
	// The decoder returns an owned allocation with exact capacity. Charge the
	// storage we actually retain, including any spare capacity from a link.
	n := cap(m.Payload)
	if n > e.limits.ReceiveBytes-e.recvBytes || e.queued == len(e.recv) {
		e.paused = true
	} else if ok, _ := e.recvBudget.check(n, true); !ok {
		e.paused = true
	} else {
		e.recv[e.recvSlot(m.Seq)] = m
		e.rx = m.Seq
		e.queued++
		e.recvBytes += n
		e.recvChanged.wake()
		e.paused = e.limits.ReceiveBytes-e.recvBytes < e.limits.MaxPlain || e.queued == len(e.recv)
	}
	if e.paused {
		wake(b.timer)
	}
	if e.recvFlags(b) != 0 || e.rx-b.advertised >= ackEvery {
		b.advertise()
	} else if b.ackBy.IsZero() {
		b.ackBy = now.Add(ackDelay)
		wake(b.timer)
	}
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
	if b != nil {
		b.advertise()
	}
	return nil
}

func (e *Engine) Recv(ctx context.Context) (session.Received, error) {
	var dst [1]session.Received
	_, err := e.RecvBatch(ctx, dst[:])
	return dst[0], err
}

func (e *Engine) RecvBatch(ctx context.Context, dst []session.Received) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		if e.queued != 0 {
			break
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
		m := e.recv[slot]
		released += cap(m.Payload)
		payload := make([]byte, len(m.Payload))
		copy(payload, m.Payload)
		m.Payload = payload
		dst[i] = m
		e.recv[slot] = session.Received{}
		e.queued--
	}
	e.recvBytes -= released
	e.storageChanged()
	e.recvBudget.release(released)
	if e.paused {
		e.resumeReceive(e.active)
		if e.active != nil {
			wake(e.active.timer)
		}
	}
	return n, nil
}
