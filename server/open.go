package server

import (
	"context"
	"crypto/rand"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// open 以固定的 epoch=1、ack=0 完成首次握手。写成功才向业务层交付会话。
func (s *Server) open(ctx context.Context, b *protocol.Binding, finishHandshake func()) (committed bool) {
	e, opened, err := s.sessions.beginOpen(ctx, b.Offer)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	defer func() {
		if !committed {
			s.sessions.abortOpen(e)
		}
	}()
	if err := b.WriteControl(ctx, opened); err != nil {
		return false
	}
	ready, err := b.ReadCandidate(ctx, wire.Ready)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	if ready.Epoch != 1 || ready.Ack != 0 {
		s.rejectCandidate(ctx, b, session.ProtocolError)
		return false
	}
	if err := s.sessions.checkOpen(ctx, e); err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	if err := b.WriteControl(ctx, wire.Control{Kind: wire.ReadyOK, Epoch: 1}); err != nil {
		return false
	}
	return s.sessions.commitOpen(e, b, finishHandshake) == nil
}

// beginOpen 在发送 OPEN_OK 前占用 SID。处于 Opening 的引擎不接受接管。
func (r *sessionRegistry) beginOpen(ctx context.Context, offer protocol.Offer) (*entry, wire.Control, error) {
	codec, err := offer.DataCodec()
	if err != nil {
		return nil, wire.Control{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return nil, wire.Control{}, session.Shutdown
	}
	if err := ctx.Err(); err != nil {
		return nil, wire.Control{}, err
	}
	var id session.ID
	for {
		rand.Read(id[:])
		if r.shard(id)[id] == nil {
			break
		}
	}
	eng, err := protocol.NewEngine(id, r.limits.Limits, codec)
	if err != nil {
		return nil, wire.Control{}, err
	}
	eng.SetLogger(r.logger)
	token, digest := secure.NewToken()
	e := &entry{engine: eng, digest: digest, epoch: 1, offer: offer}
	r.register(e)
	return e, wire.Control{Kind: wire.OpenOK, SID: id, Token: token, Epoch: 1}, nil
}

// checkOpen 在锁外写 READY_OK 前确认本次握手仍可继续。
func (r *sessionRegistry) checkOpen(ctx context.Context, e *entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return session.Shutdown
	}
	if id := e.engine.ID(); r.shard(id)[id] != e {
		return session.SessionGone
	}
	return ctx.Err()
}

func (r *sessionRegistry) abortOpen(e *entry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id := e.engine.ID(); r.shard(id)[id] == e {
		e.engine.Stop(session.SessionGone)
		r.retire(e)
	}
}

// commitOpen 在启动链路读写前订阅事件，避免遗漏提交后立即发生的断线。
func (r *sessionRegistry) commitOpen(e *entry, b *protocol.Binding, finishHandshake func()) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopping {
		return session.Shutdown
	}
	if id := e.engine.ID(); r.shard(id)[id] != e {
		return session.SessionGone
	}
	events := e.engine.Subscribe(r.changes)
	if err := e.engine.CommitOpen(b); err != nil {
		events.Discard()
		return err
	}
	finishHandshake()
	r.startHandler(e, events)
	return nil
}
