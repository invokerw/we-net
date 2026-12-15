package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// Apply the frame only while this binding owns the session. A wait for
// replay completion or receiver space must recheck ownership on wakeup.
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
			space := e.rx.changed.watch()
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
			b.resetRTO(now)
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

func (e *Engine) applyACK(b *activeBinding, f wire.Control, now time.Time) {
	if f.Ack < e.tx.ack {
		return
	}
	progress := f.Ack > e.tx.ack
	e.tx.acknowledge(f.Ack)
	wasPaused := b.peerPaused
	if f.Kind == wire.ACK {
		b.peerPaused = f.Flags == wire.Paused
	}
	if progress || wasPaused != b.peerPaused {
		b.resetRTO(now)
	}
	if progress || f.Kind == wire.ACK {
		wake(b.writer)
	}
}

func (b *activeBinding) advertise() {
	b.ackNow = true
	wake(b.writer)
}

func (e *Engine) receive(b *activeBinding, m wire.Received, now time.Time) bool {
	if m.Seq <= e.rx.received {
		e.stats.Duplicates++
		b.advertise()
		return true
	}
	if e.rx.paused {
		b.advertise()
		return false
	}
	if !e.rx.append(m) {
		b.advertise()
		wake(b.timer)
		return false
	}
	if e.rx.paused || e.rx.received-b.advertised >= ackEvery {
		b.advertise()
	} else if b.ackBy.IsZero() {
		b.ackBy = now.Add(ackDelay)
		wake(b.timer)
	}
	return true
}

// resumeReceive returns the global notification only when it is the remaining
// constraint. A local dequeue wakes the timer to install this subscription.
func (e *Engine) resumeReceive(b *activeBinding) <-chan struct{} {
	if !e.rx.paused {
		return nil
	}
	quota := e.rx.resume()
	if !e.rx.paused && b != nil {
		b.advertise()
	}
	return quota
}
