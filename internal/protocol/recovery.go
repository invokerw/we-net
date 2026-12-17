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
	// After interrupted replay the peer still owes the entire committed
	// suffix, even when only its prefix has reached our receive queue.
	if peer.Ack < e.tx.floor || peer.Ack > e.tx.tried ||
		peer.TxAck > e.rx.received || peer.TxTried < max(e.rx.received, e.committedPeerTried) {
		return Cursors{}, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
	}
	// No first writes can run until both DONEs. Thus tried is frozen
	// across candidate failures, partial ACKs and interrupted replay.
	e.reservedRx, e.reservedPeerEnd = peer.Ack, peer.TxTried
	e.replayPending = true
	e.transition(session.StateResuming, nil)
	return Cursors{e.tx.last, e.tx.tried, e.tx.ack, e.rx.received}, nil
}

func (e *Engine) detach(cause error) {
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

// Ready reports admitted DATA and the frozen first-write boundary.
func (e *Engine) Ready(kind wire.Kind, epoch uint64) wire.Control {
	e.mu.Lock()
	defer e.mu.Unlock()
	f := wire.Control{Kind: kind, Epoch: epoch, Ack: e.rx.received}
	if e.state == session.StateResuming {
		f.ReplayEnd = e.tx.tried
	}
	return f
}

// Commit publishes the peer's cursor. The client has already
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
	if peerRx > e.tx.tried || peerRx < e.tx.floor {
		return session.CursorMismatch
	}
	switch e.state {
	case session.StateResuming:
		if peerRx != e.reservedRx {
			return session.CursorMismatch
		}
		if peer.Epoch <= 1 || peer.ReplayEnd != e.reservedPeerEnd {
			return session.ProtocolError
		}
	case session.StateDetached:
		if e.replayPending {
			return session.CursorMismatch
		}
	}
	e.tx.acknowledge(peerRx)
	b := newActiveBinding(e, link, peerRx, e.tx.tried)
	b.epoch = peer.Epoch
	if local.Kind == wire.ReadyOK {
		b.first, b.firstDeadline = local, deadline
	}
	e.active = b
	if e.state == session.StateResuming {
		// An abandoned reservation must never raise the next candidate's floor.
		e.committedPeerTried = peer.ReplayEnd
		b.peerReplayEnd = peer.ReplayEnd
		e.transition(session.StateRecovering, nil)
		// Wake pre-existing capacity waiters, including an in-flight handler.
		e.tx.changed.wake()
	} else {
		e.transition(session.StateActive, nil)
	}
	e.running++
	go b.run()
	return nil
}

// Called under e.mu after either half of the completion exchange. The writer
// publishes its half only after WriteControl succeeds on this same binding.
func (e *Engine) completeResume(b *activeBinding) {
	if e.state == session.StateRecovering && b.localDone && b.peerDone {
		e.replayPending = false
		e.transition(session.StateActive, nil)
		wake(b.writer)
	}
}
