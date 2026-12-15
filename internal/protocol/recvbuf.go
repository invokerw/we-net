package protocol

import (
	"context"
	"unsafe"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// recvBuffer tracks two watermarks across bindings. Admission advances
// received, while only successful OnMessage returns advance handled.
// All mutable fields are protected by Engine.mu.
type recvBuffer struct {
	ring               []wire.Received
	budget             *Budget
	maxPlain, maxBytes int
	received, handled  uint64
	queued, bytes      int
	paused             bool
	changed            notification
}

func newRecvBuffer(l session.Limits, budget *Budget) recvBuffer {
	return recvBuffer{ring: make([]wire.Received, l.ReceiveMessages), budget: budget, maxPlain: l.MaxPlain, maxBytes: l.ReceiveBytes}
}

func (rx *recvBuffer) held() int64 {
	return int64(cap(rx.ring))*int64(unsafe.Sizeof(wire.Received{})) + int64(rx.bytes)
}

func (rx *recvBuffer) slot(seq uint64) uint64 { return (seq - 1) % uint64(len(rx.ring)) }

func (rx *recvBuffer) flags() byte {
	if rx.paused {
		return wire.Paused
	}
	return 0
}

// The low watermark leaves space for one maxPlain record whenever open.
func (rx *recvBuffer) append(m wire.Received) bool {
	n := cap(m.Payload)
	if n > rx.maxBytes-rx.bytes || rx.queued == len(rx.ring) {
		rx.paused = true
		return false
	}
	if ok, _ := rx.budget.check(n, true); !ok {
		rx.paused = true
		return false
	}
	rx.ring[rx.slot(m.Seq)] = m
	rx.received = m.Seq
	rx.queued++
	rx.bytes += n
	rx.changed.wake()
	rx.paused = rx.maxBytes-rx.bytes < rx.maxPlain || rx.queued == len(rx.ring)
	return true
}

func (rx *recvBuffer) resume() <-chan struct{} {
	bytes, slots := rx.maxBytes, len(rx.ring)
	if bytes-rx.bytes < max(rx.maxPlain, bytes-bytes/2) || slots-rx.queued < slots-slots/2 {
		return nil
	}
	if ok, changed := rx.budget.check(rx.maxPlain, false); !ok {
		return changed
	}
	rx.paused = false
	rx.changed.wake()
	return nil
}

func (rx *recvBuffer) pop(dst []wire.Received) int {
	n := min(len(dst), rx.queued)
	released := 0
	for i := range n {
		slot := rx.slot(rx.received - uint64(rx.queued) + 1)
		// Decode gave the queue sole ownership. Transfer the payload to the consumer.
		dst[i] = rx.ring[slot]
		released += cap(dst[i].Payload)
		rx.ring[slot] = wire.Received{}
		rx.queued--
	}
	rx.bytes -= released
	rx.budget.release(released)
	return n
}

func (rx *recvBuffer) discard() {
	rx.budget.release(rx.bytes)
	rx.ring, rx.bytes, rx.queued = nil, 0, 0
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
		if e.rx.queued != 0 {
			break
		}
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		ch := e.rx.changed.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	n := e.rx.pop(dst)
	e.storageChanged()
	if e.state == session.StateClosed {
		if e.rx.queued == 0 {
			e.rx.ring = nil
		}
	} else if e.rx.paused {
		e.resumeReceive(e.active)
		if e.active != nil {
			wake(e.active.timer)
		}
	}
	return n, nil
}

// ReleaseReceived gives up the receive queue when its dispatcher exits or
// when an initial handshake ends before it publishes a dispatcher.
func (e *Engine) ReleaseReceived() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rx.discard()
}
