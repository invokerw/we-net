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
	readBlocked                        bool // reader holds the next DATA until receive space opens
	advertised                         uint64
	ackNow                             bool
	ackBy                              time.Time
	sent, replayEnd                    uint64 // this binding sends (sent, txLast] in order
	epoch, peerReplayEnd               uint64
	writingDone, localDone, peerDone   bool
	pongPending, pingPending           bool
	pongID, pingID                     uint64
	pingAt, lastProbe                  time.Time
	srtt                               time.Duration
	lastIn, lastOut, rtoStart, closeBy time.Time
	timeouts                           int
}

func newActiveBinding(link ActiveLink, rx, peerRx, replayEnd uint64) *activeBinding {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	return &activeBinding{
		link: link, ctx: ctx, cancel: cancel,
		writer: make(chan struct{}, 1), timer: make(chan struct{}, 1),
		pongTaken: make(chan struct{}, 1), flow: awaitFlow,
		advertised: rx, ackNow: true,
		sent: peerRx, replayEnd: replayEnd,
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
	// A forward gap fences the whole frame, including its piggybacked ACK.
	// A legacy Gap request also requires a fresh, two-sided resume.
	seq := frame.Message.Seq
	gap := f.Kind == wire.Data && seq > e.rx && seq-e.rx > 1
	legacyGap := f.Kind == wire.ACK && f.Flags == wire.Gap && f.Ack >= e.txAck && f.Ack <= b.sent
	if gap || legacyGap {
		e.unbind(b, session.CursorMismatch)
		e.mu.Unlock()
		b.stop()
		return false
	}
	// Validate both boundaries before a piggybacked ACK can release storage.
	badDone := f.Kind == wire.ResumeDone && (e.state != session.StateRecovering || b.peerDone ||
		f.Epoch != b.epoch || f.Ack != b.replayEnd || e.rx != b.peerReplayEnd)
	newData := f.Kind == wire.Data && e.state == session.StateRecovering && seq > b.peerReplayEnd
	if f.Ack > b.sent || badDone || (newData && !(b.peerDone && b.writingDone)) {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	if newData {
		// An ordered peer can receive our DONE and send DATA before the local
		// write returns. Wait for that write to commit or the binding to retire.
		changed := e.lifecycle.changed.watch()
		e.mu.Unlock()
		<-changed
		e.mu.Lock()
		if e.active != b || e.state != session.StateActive {
			e.mu.Unlock()
			return false
		}
	}
	now := time.Now()
	b.lastIn = now
	e.applyACK(b, f, now)
	switch f.Kind {
	case wire.ResumeDone:
		b.peerDone = true
		e.completeResume(b)
	case wire.Data:
		for !e.receive(b, frame.Message, now) {
			// Keep one authenticated, in-order record at the reader while the
			// receiver is full. Its sequence and ACK of receipt are uncommitted.
			b.readBlocked = true
			wake(b.timer)
			space := e.recvChanged.watch()
			e.mu.Unlock()
			select {
			case <-space:
			case <-b.ctx.Done():
			}
			e.mu.Lock()
			if e.active != b || e.state == session.StateClosed {
				e.mu.Unlock()
				return false
			}
			now = time.Now()
		}
		if b.readBlocked {
			b.readBlocked = false
			b.lastIn = now
			e.resetRTO(b, now)
		}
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
		e.finish(f.Reason, f.Reason == session.Normal)
		e.unbind(b, f.Reason)
		e.mu.Unlock()
		b.stop()
		return false
	}
	e.mu.Unlock()
	return true
}

// Called under e.mu after either half of the completion exchange. The writer
// publishes its half only after WriteControl succeeds on this same binding.
func (e *Engine) completeResume(b *activeBinding) {
	if e.state == session.StateRecovering && b.localDone && b.peerDone {
		e.replayPending = false
		// The peer may still lose our DONE and the DATA immediately after it.
		e.deferredLast = e.txLast
		e.transition(session.StateActive, nil)
		wake(b.writer)
	}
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
		if f.Flags == wire.Paused {
			b.flow = flowPaused
		}
	}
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
	ack            uint64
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
	return b.link.WriteData(b.ctx, job.item.body, job.item.seq, job.ack)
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
			if err == nil && e.active == b && e.state != session.StateClosed {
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
			if job.control.Kind == wire.ResumeDone {
				e.mu.Lock()
				if e.active == b {
					b.writingDone, b.localDone = false, true
					e.completeResume(b)
				}
				e.mu.Unlock()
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
		return outbound{item: item, prepare: true}, true
	}
	b.sent = seq
	if seq > e.txTried {
		e.txTried = seq
		e.inflightBytes += item.plain
	}
	if b.rtoStart.IsZero() {
		e.resetRTO(b, now)
	}
	b.carried(e.rx, now)
	return outbound{item: item, ack: e.rx, retry: seq <= b.replayEnd}, true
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
		return wire.Control{Kind: wire.ACK, Flags: e.recvFlags()}
	case e.state == session.StateRecovering && !b.localDone && b.sent == b.replayEnd && e.handled == b.peerReplayEnd:
		b.writingDone = true
		return wire.Control{Kind: wire.ResumeDone, Epoch: b.epoch}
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
	if b.flow != flowOpen || (e.state == session.StateRecovering && b.sent >= b.replayEnd) {
		return 0
	}
	if b.sent < e.txTried {
		return b.sent + 1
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
	body, err := e.codec.Prepare(item.payload)
	e.mu.Lock()
	defer e.mu.Unlock()
	item.preparing = false
	if e.active == b && e.state != session.StateClosed && item.seq > e.txAck {
		if err != nil {
			e.terminate(session.ProtocolError)
		} else {
			saved := item.stored - body.StoredBytes()
			item.body, item.stored, item.prepared = body, body.StoredBytes(), true
			item.payload = nil
			e.releaseBytes(saved)
		}
	}
	e.releaseEntry(item)
	if e.active != nil && e.active != b {
		wake(e.active.writer)
	}
}
