package server

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type candidate struct {
	cancel context.CancelFunc
	offer  protocol.Offer
}

func (s *Server) rejectCandidate(ctx context.Context, b *limitedBinding, err error) {
	var reason session.Reason
	if errors.Is(err, wire.ErrInvalidFrame) {
		reason = session.ProtocolError
	} else if !errors.As(err, &reason) {
		return
	}
	s.logger.DebugContext(ctx, "candidate rejected", "reason", reason.Error())
	b.Reject(ctx, reason)
}

func (s *Server) handshake(ctx context.Context, cancel context.CancelFunc, link *admittedLink, scheme string) {
	committed, resuming := false, false
	defer func() {
		link.finishHandshake()
		if !committed {
			link.Close()
			if resuming {
				s.mu.Lock()
				s.totals.ResumeFailures++
				s.mu.Unlock()
			}
		}
	}()
	binding, err := protocol.ServerBinding(ctx, link, scheme, s.keys, secure.Hello{
		RequestsCredentials: s.authenticate != nil, CompressionMask: byte(wire.OfferedCompression(s.compression)),
		MaxPlain: uint32(s.limits.MaxPlain), GraceMS: uint32(s.grace / time.Millisecond),
	})
	if err != nil {
		return
	}
	b := newLimitedBinding(binding, s.limits)
	req, err := b.ReadCandidate(ctx, wire.Open, wire.Resume)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	resuming = req.Kind == wire.Resume
	if resuming {
		s.mu.Lock()
		s.totals.ResumeAttempts++
		s.mu.Unlock()
	}
	var principal Principal
	if s.authenticate != nil {
		authCtx, stop := context.WithTimeout(ctx, s.limits.AuthTimeout)
		principal, err = s.authenticate(authCtx, req.Credential)
		authErr := authCtx.Err()
		stop()
		if err != nil || authErr != nil {
			s.rejectCandidate(ctx, b, session.AuthDenied)
			return
		}
	}
	req.Credential = nil
	cand := &candidate{cancel: cancel, offer: binding.Offer}
	e, reply, err := s.reserve(ctx, cand, req, principal)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	defer func() {
		if !committed {
			s.mu.Lock()
			if e.candidate == cand {
				e.candidate = nil
				e.engine.Abandon(err)
				s.reconcile(time.Now())
			}
			s.mu.Unlock()
		}
	}()
	if err = b.WriteControl(ctx, reply); err != nil {
		return
	}
	ready, err := b.ReadCandidate(ctx, wire.Ready, wire.Reject)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	if resuming && ready.Kind == wire.Reject && ready.Reason == session.CursorMismatch {
		err = ready.Reason
		return
	}
	if ready.Kind != wire.Ready || ready.Epoch != reply.Epoch || ready.Ack != req.Ack || ready.ReplayEnd < req.TxTried {
		err = session.ProtocolError
		s.rejectCandidate(ctx, b, err)
		return
	}
	deadline, _ := ctx.Deadline()
	s.mu.Lock()
	s.reconcile(time.Now())
	switch {
	case s.stopping:
		err = session.Shutdown
	case e.candidate != cand:
		err = session.SessionGone
	case ctx.Err() != nil:
		err = ctx.Err()
	default:
		first := e.engine.Ready(wire.ReadyOK, reply.Epoch)
		err = e.engine.Commit(b, ready, first, deadline)
		if err == nil {
			committed = true
			e.candidate = nil
			s.removeOffline(e)
			if resuming {
				s.totals.ResumeSuccesses++
			}
			link.finishHandshake()
		}
	}
	s.mu.Unlock()
	if err != nil {
		s.rejectCandidate(ctx, b, err)
	}
}

func (s *Server) reserve(ctx context.Context, cand *candidate, req wire.Control, p Principal) (*entry, wire.Control, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconcile(time.Now())
	if s.stopping {
		return nil, wire.Control{}, session.Shutdown
	}
	if err := ctx.Err(); err != nil {
		return nil, wire.Control{}, err
	}
	if req.Kind == wire.Open {
		return s.open(cand, req, p)
	}
	e := s.sessions.shard(req.SID)[req.SID]
	if e == nil {
		return nil, wire.Control{}, session.SessionGone
	}
	if !e.digest.Matches(req.Token) || e.principal != p {
		return nil, wire.Control{}, session.AuthDenied
	}
	if err := e.offer.CheckResume(cand.offer, e.compression); err != nil {
		return nil, wire.Control{}, err
	}
	if e.candidate != nil {
		return nil, wire.Control{}, session.Busy
	}
	cur, err := e.engine.Reserve(req)
	if err != nil {
		return nil, wire.Control{}, err
	}
	e.epoch++
	e.candidate = cand
	s.reconcile(time.Now()) // an active takeover itself can exceed the detached budget
	if e.candidate != cand {
		return nil, wire.Control{}, session.SessionGone
	}
	return e, wire.Control{Kind: wire.ResumeOK, Epoch: e.epoch, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}, nil
}

func (s *Server) open(cand *candidate, req wire.Control, p Principal) (*entry, wire.Control, error) {
	compression, err := wire.SelectCompression(req.Mask, wire.CompressionMask(cand.offer.CompressionMask))
	if err != nil {
		return nil, wire.Control{}, session.Incompatible
	}
	var id session.ID
	for {
		rand.Read(id[:])
		if s.sessions.shard(id)[id] == nil {
			break
		}
	}
	token, digest := secure.NewToken()
	ok := wire.Control{Kind: wire.OpenOK, SID: id, Token: token, Epoch: 1, Compression: compression, MaxPlain: cand.offer.MaxPlain, GraceMS: cand.offer.GraceMS}
	codec, err := wire.NegotiatedData(req, ok, false)
	if err != nil {
		return nil, wire.Control{}, session.Incompatible
	}
	eng, err := protocol.NewEngine(id, s.limits.Limits, codec, s.sendBudget, s.recvBudget)
	if err != nil {
		return nil, wire.Control{}, err
	}
	e := &entry{engine: eng, digest: digest, principal: p, epoch: 1, candidate: cand, offer: cand.offer, compression: compression}
	s.register(e)
	return e, ok, nil
}
