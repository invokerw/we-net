package server

import (
	"context"
	"sync/atomic"

	"github.com/invokerw/we-net/internal/protocol"
)

// serverSession keeps one application handle across all bindings. A handle
// retained after OnClose must not keep the registry and other sessions alive.
type serverSession struct {
	protocol.Handle
	engine   *protocol.Engine
	registry atomic.Pointer[sessionRegistry]
}

func newServerSession(engine *protocol.Engine, r *sessionRegistry) *serverSession {
	s := &serverSession{Handle: engine.Session(), engine: engine}
	s.registry.Store(r)
	return s
}

func (s *serverSession) Send(ctx context.Context, payload []byte) error {
	return s.enqueue(ctx, [][]byte{payload}, true)
}

func (s *serverSession) TrySend(payload []byte) error {
	return s.enqueue(context.Background(), [][]byte{payload}, false)
}

func (s *serverSession) SendBatch(ctx context.Context, msgs [][]byte) error {
	return s.enqueue(ctx, msgs, true)
}

func (s *serverSession) enqueue(ctx context.Context, msgs [][]byte, wait bool) error {
	_, offline, err := s.engine.Enqueue(ctx, msgs, wait)
	// Enqueue has released Engine.mu. Include sends while RESUME awaits READY.
	if offline {
		if r := s.registry.Load(); r != nil {
			r.checkOffline()
		}
	}
	return err
}
