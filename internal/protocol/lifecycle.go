package protocol

import (
	"context"
	"fmt"
	"time"
	"unsafe"

	"github.com/invokerw/we-net/session"
)

type lifecycle struct {
	ctx                  context.Context
	cancel               context.CancelCauseFunc
	activeSince, offline time.Time
	changed              notification
}

func (e *Engine) transition(to session.State, cause error) {
	from := e.state
	if from == to {
		return
	}
	l := &e.lifecycle
	e.state = to
	switch to {
	case session.StateActive, session.StateRecovering:
		if from != session.StateRecovering {
			l.activeSince, l.offline = time.Now(), time.Time{}
		}
	case session.StateDetached, session.StateResuming:
		if l.offline.IsZero() {
			l.offline = time.Now()
		}
	default:
		l.offline = time.Time{}
	}
	if to == session.StateClosed && l.cancel != nil {
		e.cancelLifetime()
	}
	l.changed.wake()
	if e.changes != nil {
		e.changes.mark(e)
	}
	if e.events != nil {
		e.events.publish(from, to, cause)
	}
	if to == session.StateClosed {
		e.changes, e.events = nil, nil
	}
}

func (e *Engine) storageChanged() {
	if !e.lifecycle.offline.IsZero() && e.changes != nil {
		e.changes.mark(e)
	}
}

type Status struct {
	State                session.State
	Reason               session.Reason
	ActiveSince, Offline time.Time
	Held                 int64
	Changed              <-chan struct{}
}

// Status captures phase, original offline time, storage and the next change
// notification in one read. Held includes both rings and outstanding entries.
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	fixed := int64(unsafe.Sizeof(*e)) + int64(unsafe.Sizeof(*e.codec))
	if e.events != nil {
		fixed += int64(unsafe.Sizeof(*e.events))
	}
	held := fixed + e.tx.held() + e.rx.held()
	return Status{State: e.state, Reason: e.reason, ActiveSince: e.lifecycle.activeSince, Offline: e.lifecycle.offline, Held: held, Changed: e.lifecycle.changed.watch()}
}

func (e *Engine) Stop(reason session.Reason) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.terminate(reason)
}

// Freeze stops new sends and captures the last sequence an active writer must
// drain. Loss of that binding during shutdown immediately terminates waiters.
func (e *Engine) Freeze() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.drainReason = session.Shutdown
	e.tx.changed.wake()
	if e.active == nil {
		e.terminate(session.Shutdown)
	}
	return e.tx.last
}

// Drain waits for a frozen send queue before the bounded CLOSE exchange.
func (e *Engine) Drain(ctx context.Context, last uint64) error {
	if last != 0 {
		_ = e.WaitAck(ctx, last)
	}
	// Even after the caller's drain deadline, give the writer its bounded CLOSE
	// slot. Closing the socket immediately would hide the shutdown from the peer.
	return e.End(context.Background(), session.Shutdown)
}

// Lifetime is canceled at logical close, including a business Close while a
// reconnect is blocked in a dial, credential provider or backoff.
func (e *Engine) Lifetime() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	l := &e.lifecycle
	if l.ctx == nil {
		l.ctx, l.cancel = context.WithCancelCause(context.Background())
		if e.state == session.StateClosed {
			e.cancelLifetime()
		}
	}
	return l.ctx
}

func (e *Engine) cancelLifetime() {
	e.lifecycle.cancel(fmt.Errorf("session %x: %w", e.id, e.reason))
}

// WaitForClose joins shutdown even if the caller is an application callback
// whose context was cancelled by this very close. Its own deadline still applies.
func (e *Engine) WaitForClose(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	if context.Cause(ctx) != context.Cause(e.Lifetime()) {
		return ctx.Err()
	}
	if deadline, ok := ctx.Deadline(); ok {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case <-done:
			return nil
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
	<-done
	return nil
}
