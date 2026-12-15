package protocol

import (
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// Cursors is the coherent snapshot used by the endpoint's binding handshake.
type Cursors struct{ TxLast, TxTried, TxAck, Rx uint64 }

func (e *Engine) Cursors() Cursors {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Cursors{e.tx.last, e.tx.tried, e.tx.ack, e.rx.received}
}

// Sends held behind replay can exceed the history depth. Keep the bounded
// send queue intact across retries until the peer admits the released tail.
func (e *Engine) pinSendQueue() bool {
	return e.replayPending || e.tx.ack < e.deferredLast
}

func (e *Engine) resumeFloor() uint64 {
	if e.pinSendQueue() {
		return e.tx.floor
	}
	return e.tx.historyFloor(e.tx.last)
}

// Reserve checks both cursors against one snapshot before fencing an old link.
// The peer may commit even if READY_OK is lost. Keep the promised suffix and
// its boundary across candidate failures as well as interrupted replay.
func (e *Engine) Reserve(peer wire.Control) (Cursors, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return Cursors{}, e.reason
	}
	if e.drainReason == session.Shutdown {
		return Cursors{}, session.Shutdown
	}
	if e.state == session.StateResuming {
		return Cursors{}, session.Busy
	}
	if peer.Ack < e.tx.ack || peer.Ack < e.resumeFloor() || peer.Ack > e.tx.tried || peer.TxAck > e.rx.received || e.rx.received > peer.TxTried {
		return Cursors{}, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
	}
	e.reservedRx = peer.Ack
	if !e.replayPending {
		e.reservedLast = e.tx.last
		e.replayPending = true
	}
	e.transition(session.StateResuming, nil)
	return Cursors{e.tx.last, e.tx.tried, e.tx.ack, e.rx.received}, nil
}

func (e *Engine) detach(cause error) {
	e.tx.budget.release(e.tx.discardThrough(e.resumeFloor()))
	e.transition(session.StateDetached, cause)
	e.tx.changed.wake()
}

// Abandon releases an uncommitted candidate without acknowledging any data.
func (e *Engine) Abandon(cause error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateOpening || e.state == session.StateResuming {
		e.detach(cause)
	}
}

// Ready reports the current receive flow and the outbound tail frozen by Reserve.
// Keep this snapshot until Commit, even if the application consumes more DATA.
func (e *Engine) Ready(kind wire.Kind, epoch uint64) wire.Control {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Global receive quota may have become available while detached.
	e.resumeReceive(nil)
	f := wire.Control{Kind: kind, Epoch: epoch, Ack: e.rx.received, Flags: e.rx.flags()}
	if e.state == session.StateResuming {
		f.ReplayEnd = e.reservedLast
	}
	return f
}

// Commit publishes the peer's cursor and receive flow. The client has already
// sent its local READY. The server must write its local READY_OK before DATA.
func (e *Engine) Commit(link ActiveLink, peer, local wire.Control, deadline time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return e.reason
	}
	if e.active != nil {
		return session.Busy
	}
	if link == nil {
		return errors.New("protocol: nil active link")
	}
	peerRx := peer.Ack
	if peerRx < e.tx.ack || peerRx > e.tx.tried || peerRx < e.tx.floor {
		return session.CursorMismatch
	}
	var replayEnd uint64
	switch e.state {
	case session.StateResuming:
		if peerRx != e.reservedRx || peer.ReplayEnd < e.rx.received {
			return session.CursorMismatch
		}
		if peer.Epoch <= 1 {
			return session.ProtocolError
		}
		replayEnd = e.reservedLast
	case session.StateDetached:
		if e.replayPending || peerRx < e.resumeFloor() {
			return session.CursorMismatch
		}
		replayEnd = e.tx.last
	}
	e.tx.acknowledge(peerRx)
	b := newActiveBinding(e, link, peerRx, replayEnd)
	b.peerPaused = peer.Flags == wire.Paused
	if local.Kind == wire.ReadyOK {
		b.first, b.firstDeadline = local, deadline
	}
	// A dequeue between Ready and Commit can reopen a paused receiver while
	// there is no writer to notify. Only advertise again if the snapshot changed.
	b.ackNow = local.Flags != e.rx.flags()
	e.active = b
	if e.state == session.StateResuming {
		b.epoch, b.peerReplayEnd = peer.Epoch, peer.ReplayEnd
		e.transition(session.StateRecovering, nil)
		// Wake pre-existing capacity waiters, including an in-flight handler.
		e.tx.changed.wake()
	} else {
		e.transition(session.StateActive, nil)
	}
	e.resumeReceive(b)
	e.running++
	go b.run()
	return nil
}

// Called under e.mu after either half of the completion exchange. The writer
// publishes its half only after WriteControl succeeds on this same binding.
func (e *Engine) completeResume(b *activeBinding) {
	if e.state == session.StateRecovering && b.localDone && b.peerDone {
		e.replayPending = false
		// The peer may still lose our DONE and the DATA immediately after it.
		e.deferredLast = e.tx.last
		e.transition(session.StateActive, nil)
		wake(b.writer)
	}
}
