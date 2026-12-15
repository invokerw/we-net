package server

import (
	"context"
	"errors"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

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
		if !committed {
			link.finishHandshake()
			link.Close()
			if resuming {
				s.sessions.resumeFailed()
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
	b := newLimitedBinding(binding, link, s.limits)
	req, err := b.ReadCandidate(ctx, wire.Open, wire.Resume)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	resuming = req.Kind == wire.Resume
	if resuming {
		s.sessions.resumeAttempted()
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
	cand, reply, err := s.sessions.reserve(ctx, cancel, binding.Offer, req, principal)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	defer func() {
		if !committed {
			s.sessions.abandon(cand, err)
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
	if err = s.sessions.commit(ctx, cand, b, ready); err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	committed = true
}
