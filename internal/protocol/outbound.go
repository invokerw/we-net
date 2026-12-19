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
	for e.active == b {
		if ctrl := b.nextControl(); ctrl.Kind != 0 {
			ctrl.Ack = e.rx.received
			b.carried(e.rx.received, time.Now())
			return outbound{control: ctrl}, true
		}
		if b.sent == e.tx.last || (e.state == session.StateRecovering && b.sent >= b.replayEnd) {
			return outbound{}, true
		}
		seq := b.sent + 1
		item := e.tx.lookup(seq)
		if item.preparing {
			return outbound{}, true
		}
		if !item.prepared {
			item.refs++
			item.preparing = true
			return outbound{item: item, prepare: true}, true
		}
		if !b.takeDataSlot() {
			continue
		}
		now := time.Now()
		item.refs++
		retry := seq <= e.tx.tried
		if !retry {
			e.tx.startWrite(item)
		}
		b.sent = seq
		if b.rtoStart.IsZero() {
			b.resetRTO(now)
		}
		b.carried(e.rx.received, now)
		return outbound{item: item, ack: e.rx.received, retry: retry}, true
	}
	return outbound{}, false
}

func (b *activeBinding) carried(rx uint64, now time.Time) {
	b.advertised, b.lastOut = rx, now
	b.ackBy = time.Time{}
}

func (b *activeBinding) nextControl() wire.Control {
	e := b.engine
	switch {
	case e.state == session.StateClosed:
		return wire.Control{Kind: wire.Close, Reason: e.reason}
	case b.ackNow:
		b.ackNow = false
		return wire.Control{Kind: wire.ACK}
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
		b.pingAt = time.Now()
		wake(b.timer)
		return wire.Control{Kind: wire.Ping, PingID: b.pingID}
	default:
		return wire.Control{}
	}
}

func (e *Engine) prepare(b *activeBinding, job outbound) {
	item := job.item
	body, err := e.codec.EncodeBody(item.payload)
	e.mu.Lock()
	defer e.mu.Unlock()
	item.preparing = false
	if e.active == b && e.state != session.StateClosed && item.seq > e.tx.ack {
		if err != nil {
			e.terminate(session.ProtocolError)
		} else {
			// 更新内存统计
			e.tx.bytes -= uint64(item.stored - body.StoredBytes())
			item.body, item.stored, item.prepared = body, body.StoredBytes(), true
			item.payload = nil
		}
	}
	e.tx.releaseEntry(item)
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
	e.mu.Unlock()
}
