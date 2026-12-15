package protocol

import (
	"context"

	"github.com/invokerw/we-net/session"
)

// The application handle stays identical across bindings. Only its methods
// and optional capabilities are visible to event handlers and Connect callers.
type applicationSession struct{ engine *Engine }

// Handle exposes application capabilities without leaking the engine.
type Handle interface {
	session.Session
	session.BatchSender
	session.Diagnostics
}

func (e *Engine) Session() Handle { return applicationSession{e} }

func (s applicationSession) ID() session.ID { return s.engine.ID() }

func (s applicationSession) Context() any {
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	return s.engine.appContext
}

func (s applicationSession) SetContext(value any) {
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	s.engine.appContext = value
}

func (s applicationSession) Send(ctx context.Context, payload []byte) error {
	_, err := s.engine.Send(ctx, payload)
	return err
}

func (s applicationSession) TrySend(payload []byte) error {
	_, err := s.engine.TrySend(payload)
	return err
}

func (s applicationSession) SendBatch(ctx context.Context, payloads [][]byte) error {
	_, err := s.engine.SendBatch(ctx, payloads)
	return err
}

func (s applicationSession) Stats() session.Stats {
	e := s.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	stats := e.statsLocked()
	if e.state != session.StateClosed {
		stats.AckChanged = e.tx.ackChanged.watch()
	}
	return stats
}

func (s applicationSession) Close(ctx context.Context) error {
	e := s.engine
	fromHandler := ctx.Value(handlerSessionKey{}) == e
	_, bounded := ctx.Deadline()
	e.mu.Lock()
	first := e.drainReason == 0
	if first {
		e.drainReason = session.Normal
		e.tx.changed.wake()
	}
	last := e.tx.last
	// An OnMessage drain can depend on its own return, either directly for
	// deferred DATA or through the other peer's receive window. Callers can
	// replace the callback context, so never wait indefinitely in this case.
	// Before READY we do not yet know the peer's replay boundary.
	needsHandler := e.state != session.StateRecovering || e.rx.handled < e.active.peerReplayEnd
	blocked := e.state != session.StateClosed && e.replayPending && last > e.tx.ack &&
		needsHandler && (fromHandler || !bounded)
	e.mu.Unlock()
	if blocked && ctx.Err() == nil {
		// Let the callback return without throwing away its enqueued reply.
		// One drain owns the close, even if multiple callbacks request it.
		if first {
			go s.drain(ctx, last)
		}
		return session.ErrWouldBlock
	}
	return s.drain(ctx, last)
}

func (s applicationSession) drain(ctx context.Context, last uint64) error {
	e := s.engine
	var err error
	if last > 0 {
		err = e.WaitAck(ctx, last)
	}
	closeErr := e.End(ctx, session.Normal)
	if err != nil {
		return err
	}
	return closeErr
}
