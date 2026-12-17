package protocol

import (
	"context"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// recvBuffer tracks two watermarks across bindings. Admission advances
// received, while only successful OnMessage returns advance handled.
// All mutable fields are protected by Engine.mu.
type recvBuffer struct {
	ring              []wire.Received
	received, handled uint64
	queued            int
	bytes             uint64
	changed           notification
}

func newRecvBuffer(l session.Limits) recvBuffer {
	return recvBuffer{ring: make([]wire.Received, l.ReceiveMessages)}
}

func (rx *recvBuffer) slot(seq uint64) uint64 { return (seq - 1) % uint64(len(rx.ring)) }

func (rx *recvBuffer) append(m wire.Received) {
	rx.ring[rx.slot(m.Seq)] = m
	rx.received = m.Seq
	rx.queued++
	rx.bytes += uint64(cap(m.Payload))
	rx.changed.wake()
}

func (rx *recvBuffer) pop(dst []wire.Received) int {
	n := min(len(dst), rx.queued)
	for i := range n {
		slot := rx.slot(rx.received - uint64(rx.queued) + 1)
		// Decode gave the queue sole ownership. Transfer the payload to the consumer.
		dst[i] = rx.ring[slot]
		rx.bytes -= uint64(cap(dst[i].Payload))
		rx.ring[slot] = wire.Received{}
		rx.queued--
	}
	return n
}

func (rx *recvBuffer) discard() {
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
	if e.state == session.StateClosed && e.rx.queued == 0 {
		e.rx.ring = nil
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
