package protocol

import (
	"context"
	"time"
)

const (
	ackDelay      = 20 * time.Millisecond
	ackEvery      = 16
	initialRTO    = 500 * time.Millisecond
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

func (e *Engine) resetRTO(b *activeBinding, now time.Time) {
	b.timeouts = 0
	b.rtoStart = time.Time{}
	if b.flow == flowOpen && e.txAck < b.sent {
		b.rtoStart = now
	}
	wake(b.timer)
}

// One timer drives ACK delay, the oldest unacknowledged DATA, flow probes and
// liveness. It can fence a stalled write without waiting for network I/O.
func (e *Engine) timerLoop(b *activeBinding) {
	t := time.NewTimer(idleTimeout)
	defer t.Stop()
	for {
		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		next := b.closeBy
		var quota <-chan struct{}
		if next.IsZero() {
			quota = e.resumeReceive(b)
			next = b.deadline(now)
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
		case <-quota:
		case <-b.ctx.Done():
			return
		}
	}
}

// deadline performs due work and returns the next absolute deadline. A due
// return value asks the caller to detach under the same generation check.
func (b *activeBinding) deadline(now time.Time) time.Time {
	next := b.lastIn.Add(idleTimeout)
	if b.readBlocked {
		// ACKs and probes may be waiting behind the DATA held by our reader.
		next = now.Add(idleTimeout)
	} else if !next.After(now) {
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
	if !b.readBlocked && !b.rtoStart.IsZero() {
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
		if b.flow != flowOpen && b.lastProbe.Before(last) {
			last = b.lastProbe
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
