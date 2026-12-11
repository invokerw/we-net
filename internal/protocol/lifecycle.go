package protocol

import (
	"context"
	"fmt"
	"net"
	"time"
	"unsafe"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type Transition struct {
	From, To session.State
	Cause    error
}

type lifecycle struct {
	ctx                  context.Context
	cancel               context.CancelCauseFunc
	activeSince, offline time.Time
	changed              notification
	notify               func(Transition)
	dirty                func()
	checkOffline         func()
	queue                []Transition
	dispatching          bool
}

// Observe is installed before the first binding. notify runs serially outside
// the engine lock. dirty may only signal the registry to refresh its snapshot.
func (e *Engine) Observe(notify func(Transition), dirty, checkOffline func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lifecycle.notify, e.lifecycle.dirty, e.lifecycle.checkOffline = notify, dirty, checkOffline
}

func (e *Engine) transition(to session.State, cause error) {
	from := e.state
	if from == to {
		return
	}
	l := &e.lifecycle
	e.state = to
	switch to {
	case session.StateActive:
		l.activeSince, l.offline = time.Now(), time.Time{}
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
	if l.dirty != nil {
		l.dirty()
	}
	if to == session.StateClosed {
		l.dirty, l.checkOffline = nil, nil
	}
	if l.notify != nil {
		l.queue = append(l.queue, Transition{from, to, cause})
		if !l.dispatching {
			l.dispatching = true
			go e.dispatch()
		}
	}
}

func (e *Engine) dispatch() {
	for {
		e.mu.Lock()
		l := &e.lifecycle
		batch := l.queue
		l.queue = nil
		if len(batch) == 0 {
			l.dispatching = false
			if e.state == session.StateClosed {
				l.notify = nil
			}
			e.mu.Unlock()
			return
		}
		fn := l.notify
		e.mu.Unlock()
		for _, tr := range batch {
			fn(tr)
		}
	}
}

func (e *Engine) storageChanged() {
	if !e.lifecycle.offline.IsZero() && e.lifecycle.dirty != nil {
		e.lifecycle.dirty()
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
	slots := int64(cap(e.tx))*int64(unsafe.Sizeof((*sendEntry)(nil))) + int64(cap(e.recv))*int64(unsafe.Sizeof(wire.Received{}))
	fixed := int64(unsafe.Sizeof(*e)) + int64(unsafe.Sizeof(*e.codec))
	held := fixed + slots + int64(e.entries)*int64(unsafe.Sizeof(sendEntry{})) + int64(e.sendBytes) + int64(e.recvBytes)
	return Status{State: e.state, Reason: e.reason, ActiveSince: e.lifecycle.activeSince, Offline: e.lifecycle.offline, Held: held, Changed: e.lifecycle.changed.watch()}
}

// Reserve checks both cursors against one snapshot before fencing an old link.
// The pending queue pins the promised suffix until commit or abandonment.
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
	if peer.Ack < e.txAck || peer.Ack < e.historyFloor(e.txLast) || peer.Ack > e.txTried || peer.TxAck > e.rx || e.rx > peer.TxTried {
		return Cursors{}, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
	}
	e.reservedRx, e.reservedLast = peer.Ack, e.txLast
	e.transition(session.StateResuming, nil)
	return Cursors{e.txLast, e.txTried, e.txAck, e.rx}, nil
}

func (e *Engine) detach(cause error) {
	e.sendBudget.release(e.discardThrough(e.historyFloor(e.txLast)))
	e.transition(session.StateDetached, cause)
	e.sendChanged.wake()
}

// Abandon releases an uncommitted candidate without acknowledging any data.
func (e *Engine) Abandon(cause error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateOpening || e.state == session.StateResuming {
		e.detach(cause)
	}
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
	e.sendChanged.wake()
	if e.active == nil {
		e.terminate(session.Shutdown)
	}
	return e.txLast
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
