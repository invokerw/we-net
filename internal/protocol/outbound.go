package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// A prepared entry is pinned until WriteData returns, even when acknowledged
// concurrently. Preparation itself is also pinned and runs outside the mutex.
type outbound struct {
	control        wire.Control
	item           *sendEntry
	ack            uint64
	prepare, retry bool
}

func (e *Engine) nextWrite(b *activeBinding) (outbound, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active != b {
		return outbound{}, false
	}
	now := time.Now()
	if ctrl := b.nextControl(now); ctrl.Kind != 0 {
		ctrl.Ack = e.rx.received
		b.carried(e.rx.received, now)
		return outbound{control: ctrl}, true
	}
	seq := b.nextSequence()
	if seq == 0 {
		return outbound{}, true
	}
	item := e.tx.lookup(seq)
	if item.preparing {
		return outbound{}, true
	}
	item.refs++
	if !item.prepared {
		item.preparing = true
		return outbound{item: item, prepare: true}, true
	}
	b.sent = seq
	e.tx.markTried(item)
	if b.rtoStart.IsZero() {
		b.resetRTO(now)
	}
	b.carried(e.rx.received, now)
	return outbound{item: item, ack: e.rx.received, retry: seq <= b.replayEnd}, true
}

func (b *activeBinding) carried(rx uint64, now time.Time) {
	b.advertised, b.lastOut = rx, now
	b.ackBy = time.Time{}
}

func (b *activeBinding) nextControl(now time.Time) wire.Control {
	e := b.engine
	switch {
	case e.state == session.StateClosed:
		return wire.Control{Kind: wire.Close, Reason: e.reason}
	case b.ackNow:
		b.ackNow = false
		return wire.Control{Kind: wire.ACK, Flags: e.rx.flags()}
	case e.state == session.StateRecovering && !b.localDone && b.sent == b.replayEnd && e.rx.handled == b.peerReplayEnd:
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

func (b *activeBinding) nextSequence() uint64 {
	e := b.engine
	if b.peerPaused || (e.state == session.StateRecovering && b.sent >= b.replayEnd) {
		return 0
	}
	return e.tx.nextSequence(b.sent)
}

func (e *Engine) prepare(b *activeBinding, job outbound) {
	item := job.item
	body, err := e.codec.Prepare(item.payload)
	e.mu.Lock()
	defer e.mu.Unlock()
	item.preparing = false
	if e.active == b && e.state != session.StateClosed && item.seq > e.tx.ack {
		if err != nil {
			e.terminate(session.ProtocolError)
		} else {
			saved := item.stored - body.StoredBytes()
			item.body, item.stored, item.prepared = body, body.StoredBytes(), true
			item.payload = nil
			e.tx.releaseBytes(saved)
		}
	}
	e.tx.releaseEntry(item)
	e.storageChanged()
	if e.active != nil && e.active != b {
		wake(e.active.writer)
	}
}

// Every writer must release its pinned entry, even after a takeover. Only
// the current binding can commit the successful write to session statistics.
func (e *Engine) finishWrite(b *activeBinding, job outbound, err error) {
	e.mu.Lock()
	if err == nil && e.active == b && e.state != session.StateClosed {
		e.stats.Sent++
		if job.retry {
			e.stats.Retransmits++
		}
	}
	e.tx.releaseEntry(job.item)
	e.storageChanged()
	e.mu.Unlock()
}
