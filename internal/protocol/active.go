package protocol

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type peerFlow uint8

const (
	awaitFlow peerFlow = iota
	flowOpen
	flowPaused
)

// All mutable protocol fields below are protected by Engine.mu. A fresh
// pointer on each activation fences even a late completion on a closed link.
type activeBinding struct {
	link                     ActiveLink
	ctx                      context.Context
	cancel                   context.CancelFunc
	stopOnce                 sync.Once
	writer, timer, pongTaken chan struct{}

	first                              wire.Control
	firstDeadline                      time.Time
	flow                               peerFlow
	rxHigh, advertised                 uint64
	ackNow                             bool
	ackBy                              time.Time
	retryAfter, retryEnd               uint64 // pending interval (after, end]
	oldestRetry, gapWriting            bool
	pongPending, pingPending           bool
	pongID, pingID                     uint64
	pingAt, lastProbe                  time.Time
	srtt                               time.Duration
	lastIn, lastOut, rtoStart, closeBy time.Time
	timeouts                           int
}

func newActiveBinding(link ActiveLink, rx, ack, tried uint64) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	return &activeBinding{
		link: link, ctx: ctx, cancel: cancel,
		writer: make(chan struct{}, 1), timer: make(chan struct{}, 1),
		pongTaken: make(chan struct{}, 1), flow: awaitFlow,
		rxHigh: rx, advertised: rx, ackNow: true,
		retryAfter: ack, retryEnd: tried,
		lastIn: now, lastOut: now, lastProbe: now,
	}
}

func wake(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (b *activeBinding) stop() {
	b.stopOnce.Do(func() {
		b.cancel()
		b.link.Close()
	})
}

func (e *Engine) run(b *activeBinding) {
	var loops sync.WaitGroup
	loops.Go(func() { e.readLoop(b) })
	loops.Go(func() { e.timerLoop(b) })
	e.writeLoop(b)
	loops.Wait()
	e.mu.Lock()
	e.running--
	if e.running == 0 {
		e.idle.wake()
	}
	e.mu.Unlock()
}

func (e *Engine) readLoop(b *activeBinding) {
	for {
		f, err := b.link.ReadActive(b.ctx, e.codec)
		if err != nil {
			if errors.Is(err, wire.ErrInvalidFrame) {
				e.mu.Lock()
				if e.active == b {
					e.terminate(session.ProtocolError)
				}
				e.mu.Unlock()
			} else {
				e.disconnect(b, err)
			}
			return
		}
		if !e.acceptFrame(b, f) {
			return
		}
		if f.Control.Kind == wire.Ping {
			// The single reply slot applies backpressure to inbound probes.
			select {
			case <-b.pongTaken:
			case <-b.ctx.Done():
				return
			}
		}
	}
}

func (e *Engine) acceptFrame(b *activeBinding, frame ActiveFrame) bool {
	e.mu.Lock()
	if e.active != b || e.state == session.StateClosed {
		e.mu.Unlock()
		return false
	}
	f := frame.Control
	if f.Ack > e.txTried {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	now := time.Now()
	b.lastIn = now
	e.applyACK(b, f, now)
	switch f.Kind {
	case wire.Data:
		e.receive(b, frame.Message, now)
	case wire.Ping:
		b.pongID, b.pongPending = f.PingID, true
		b.advertise()
	case wire.Pong:
		if f.PingID == b.pingID && !b.pingAt.IsZero() {
			sample := now.Sub(b.pingAt)
			if b.srtt == 0 {
				b.srtt = sample
			} else {
				b.srtt += (sample - b.srtt) / 8
			}
			b.pingAt = time.Time{}
			wake(b.timer)
		}
	case wire.Close:
		e.terminate(f.Reason)
		e.unbind(b, f.Reason)
		e.mu.Unlock()
		b.stop()
		return false
	}
	e.mu.Unlock()
	return true
}

func (e *Engine) applyACK(b *activeBinding, f wire.Control, now time.Time) {
	if f.Ack < e.txAck {
		return
	}
	progress := f.Ack > e.txAck
	e.acknowledge(f.Ack)
	previous := b.flow
	if f.Kind == wire.ACK {
		b.flow = flowOpen
		switch f.Flags {
		case wire.Paused:
			b.flow = flowPaused
		case wire.Gap:
			if !b.gapWriting && b.retryAfter >= b.retryEnd {
				b.retryAfter = f.Ack
			}
			b.retryEnd = e.txTried
		}
	}
	b.retryAfter = max(b.retryAfter, e.txAck)
	if progress || previous != b.flow {
		e.resetRTO(b, now)
	}
	if progress || f.Kind == wire.ACK {
		wake(b.writer)
	}
}

// A prepared entry is pinned until WriteData returns, even when acknowledged
// concurrently. Preparation itself is also pinned and runs outside the mutex.
type outbound struct {
	control        wire.Control
	item           *sendEntry
	seq, ack       uint64
	prepare, retry bool
}

// Each DATA write assembles one frame and ciphertext. The fixed record size
// and this process-wide bound limit their storage while I/O is blocked.
// Control writes have their own slot on each binding.
var dataWriteSlots = make(chan struct{}, 64)

func (b *activeBinding) writeData(job outbound) error {
	select {
	case dataWriteSlots <- struct{}{}:
		defer func() { <-dataWriteSlots }()
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
	return b.link.WriteData(b.ctx, job.item.body, job.seq, job.ack)
}

func (e *Engine) writeLoop(b *activeBinding) {
	if b.first.Kind != 0 {
		ctx, cancel := context.WithDeadline(b.ctx, b.firstDeadline)
		err := b.link.WriteControl(ctx, b.first)
		cancel()
		if err != nil {
			e.disconnect(b, err)
			return
		}
	}
	for {
		job, active := e.nextWrite(b)
		if !active {
			return
		}
		switch {
		case job.prepare:
			e.prepare(b, job)
		case job.item != nil:
			err := b.writeData(job)
			e.mu.Lock()
			b.gapWriting = false
			if err == nil && e.active == b && e.state == session.StateActive {
				e.stats.Sent++
				if job.retry {
					e.stats.Retransmits++
				}
			}
			e.releaseEntry(job.item)
			e.mu.Unlock()
			if err != nil {
				e.disconnect(b, err)
				return
			}
		case job.control.Kind != 0:
			err := b.link.WriteControl(b.ctx, job.control)
			if err != nil {
				e.disconnect(b, err)
				return
			}
			if job.control.Kind == wire.Close {
				// Some ordered links queue writes locally. Keep the final
				// record alive until peer EOF or the existing close deadline.
				<-b.ctx.Done()
				return
			}
		default:
			select {
			case <-b.writer:
			case <-b.ctx.Done():
				return
			}
		}
	}
}

func (e *Engine) nextWrite(b *activeBinding) (outbound, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active != b {
		return outbound{}, false
	}
	now := time.Now()
	if ctrl := e.nextControl(b, now); ctrl.Kind != 0 {
		ctrl.Ack = e.rx
		b.carried(e.rx, now)
		return outbound{control: ctrl}, true
	}
	seq := e.nextSequence(b)
	if seq == 0 {
		return outbound{}, true
	}
	item := e.tx[e.txSlot(seq)]
	if item.preparing {
		return outbound{}, true
	}
	item.refs++
	if !item.prepared {
		item.preparing = true
		return outbound{item: item, seq: seq, prepare: true}, true
	}
	retry := seq <= e.txTried
	if retry {
		b.oldestRetry = false
		if b.retryAfter < b.retryEnd && seq == b.retryAfter+1 {
			b.gapWriting = true
			b.retryAfter = seq
		}
	} else {
		e.txTried = seq
		e.inflightBytes += item.plain
		if b.rtoStart.IsZero() {
			e.resetRTO(b, now)
		}
	}
	b.carried(e.rx, now)
	return outbound{item: item, seq: seq, ack: e.rx, retry: retry}, true
}

func (b *activeBinding) carried(rx uint64, now time.Time) {
	b.advertised, b.lastOut = rx, now
	b.ackBy = time.Time{}
}

func (e *Engine) nextControl(b *activeBinding, now time.Time) wire.Control {
	switch {
	case e.state == session.StateClosed:
		return wire.Control{Kind: wire.Close, Reason: e.reason}
	case b.ackNow:
		b.ackNow = false
		return wire.Control{Kind: wire.ACK, Flags: e.recvFlags(b)}
	case b.pongPending:
		b.pongPending = false
		wake(b.pongTaken)
		return wire.Control{Kind: wire.Pong, PingID: b.pongID}
	case b.pingPending:
		b.pingPending = false
		b.pingID++
		b.pingAt, b.lastProbe = now, now
		wake(b.timer)
		return wire.Control{Kind: wire.Ping, PingID: b.pingID}
	default:
		return wire.Control{}
	}
}

func (e *Engine) nextSequence(b *activeBinding) uint64 {
	if b.flow != flowOpen {
		return 0
	}
	if b.oldestRetry && e.txAck < e.txTried {
		return e.txAck + 1
	}
	if b.retryAfter < b.retryEnd {
		return b.retryAfter + 1
	}
	if e.txTried == e.txLast || e.txTried-e.txAck >= uint64(e.limits.InflightMessages) {
		return 0
	}
	seq := e.txTried + 1
	if e.tx[e.txSlot(seq)].plain > e.limits.InflightBytes-e.inflightBytes {
		return 0
	}
	return seq
}

func (e *Engine) prepare(b *activeBinding, job outbound) {
	item := job.item
	body, err := e.codec.Prepare(item.msg)
	e.mu.Lock()
	defer e.mu.Unlock()
	item.preparing = false
	if e.active == b && e.state == session.StateActive && job.seq > e.txAck {
		if err != nil {
			e.terminate(session.ProtocolError)
		} else {
			saved := item.stored - body.StoredBytes()
			item.body, item.stored, item.prepared = body, body.StoredBytes(), true
			item.msg = session.Message{}
			e.releaseBytes(saved)
		}
	}
	e.releaseEntry(item)
	if e.active != nil && e.active != b {
		wake(e.active.writer)
	}
}
