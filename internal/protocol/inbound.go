package protocol

import (
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// Apply the frame only while this binding owns the session. Recheck ownership
// on wakeup if we have to wait for replay completion.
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
	gap := f.Kind == wire.Data && seq > e.rx.received && seq-e.rx.received > 1
	legacyGap := f.Kind == wire.ACK && f.Flags == wire.Gap && f.Ack >= e.tx.ack && f.Ack <= b.sent
	if gap || legacyGap {
		e.unbind(b, session.CursorMismatch)
		e.mu.Unlock()
		b.stop()
		return false
	}
	// Validate both boundaries before a piggybacked ACK can release storage.
	badDone := f.Kind == wire.ResumeDone && (e.state != session.StateRecovering || b.peerDone ||
		f.Epoch != b.epoch || f.Ack != b.replayEnd || e.rx.received != b.peerReplayEnd)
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
	// A full queue still admits controls and duplicates. Only the next new
	// DATA can overflow. Snapshot before discard and log outside the lock.
	if f.Kind == wire.Data && seq > e.rx.received && e.rx.queued == len(e.rx.ring) {
		logger, state, rx := e.logger, e.state, e.rx.received
		queued, capacity := e.rx.queued, len(e.rx.ring)
		e.terminate(session.ReceiveQueueFull)
		e.mu.Unlock()
		logger.Warn("session receive queue full", "sid", hex.EncodeToString(e.id[:]),
			"epoch", b.epoch, "state", state, "queued", queued, "capacity", capacity,
			"received", rx, "rejected", seq)
		return false
	}
	now := time.Now()
	b.lastIn = now
	if f.Ack > e.tx.ack {
		e.tx.acknowledge(f.Ack)
		b.resetRTO(now)
	}
	switch f.Kind {
	case wire.ResumeDone:
		b.peerDone = true
		e.completeResume(b)
	case wire.Data:
		if seq <= e.rx.received {
			e.stats.Duplicates++
			b.advertise()
			break
		}
		e.rx.append(frame.Message)
		if e.rx.received-b.advertised >= ackEvery {
			b.advertise()
		} else if b.ackBy.IsZero() {
			b.ackBy = now.Add(ackDelay)
			wake(b.timer)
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

func (b *activeBinding) advertise() {
	b.ackNow = true
	wake(b.writer)
}
