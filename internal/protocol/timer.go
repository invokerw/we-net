package protocol

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/session"
)

const (
	ackDelay      = 20 * time.Millisecond
	ackEvery      = 16
	initialRTO    = 500 * time.Millisecond
	resumeTimeout = 10 * time.Second
	probeInterval = 10 * time.Second
	idleTimeout   = 30 * time.Second
	closeGrace    = 250 * time.Millisecond
)

func (b *activeBinding) rto() time.Duration {
	if b.srtt == 0 {
		return initialRTO
	}
	return min(3*time.Second, max(200*time.Millisecond, 2*b.srtt+ackDelay))
}

func (b *activeBinding) resetRTO(now time.Time) {
	b.timeouts = 0
	b.rtoStart = time.Time{}
	if b.engine.tx.ack < b.sent {
		b.rtoStart = now
	}
	wake(b.timer)
}

// One timer drives ACK delay, the oldest unacknowledged DATA, probes,
// liveness and the absolute deadline for this binding's replay.
func (b *activeBinding) timerLoop() {
	e := b.engine
	t := time.NewTimer(idleTimeout)
	defer t.Stop()
	for {
		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		var resumeBy time.Time
		if e.state == session.StateRecovering {
			resumeBy = e.lifecycle.activeSince.Add(resumeTimeout)
			if !resumeBy.After(now) {
				// Keep the binding for the bounded CLOSE exchange. Snapshot
				// progress before discard and invoke the logger outside the lock.
				logger, sent, acked := e.logger, b.sent, e.tx.ack
				received, handled := e.rx.received, e.rx.handled
				localDone, peerDone := b.localDone, b.peerDone
				e.terminate(session.SessionGone)
				e.mu.Unlock()
				logger.Warn("session resume timeout", "sid", hex.EncodeToString(e.id[:]),
					"epoch", b.epoch, "timeout", resumeTimeout,
					"sent", sent, "acked", acked, "replay_end", b.replayEnd,
					"received", received, "handled", handled, "peer_replay_end", b.peerReplayEnd,
					"local_done", localDone, "peer_done", peerDone)
				continue
			}
		}
		next := b.closeBy
		if next.IsZero() {
			next = b.deadline(now)
			if !resumeBy.IsZero() && resumeBy.Before(next) {
				next = resumeBy
			}
		}
		if !next.After(now) {
			e.unbind(b, context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		e.mu.Unlock()
		t.Reset(time.Until(next))
		select {
		case <-t.C:
		case <-b.timer:
		case <-b.ctx.Done():
			return
		}
	}
}

// deadline performs due work and returns the next absolute deadline. A due
// return value asks the caller to detach under the same generation check.
func (b *activeBinding) deadline(now time.Time) time.Time {
	next := b.lastIn.Add(idleTimeout)
	if !next.After(now) {
		return next
	}
	if !b.ackBy.IsZero() {
		if !b.ackBy.After(now) {
			b.ackBy = time.Time{}
			b.advertise()
		} else if b.ackBy.Before(next) {
			next = b.ackBy
		}
	}
	if !b.rtoStart.IsZero() {
		due := b.rtoStart.Add(b.rto())
		if !due.After(now) {
			b.timeouts++
			switch b.timeouts {
			case 1, 2:
				b.pingPending = true
			default:
				return now
			}
			wake(b.writer)
			b.rtoStart = now
			due = now.Add(b.rto())
		}
		if due.Before(next) {
			next = due
		}
	}
	if !b.pingPending {
		last := b.lastIn
		if b.lastOut.After(last) {
			last = b.lastOut
		}
		due := last.Add(probeInterval)
		if !due.After(now) {
			b.pingPending = true
			wake(b.writer)
		} else if due.Before(next) {
			next = due
		}
	}
	return next
}
