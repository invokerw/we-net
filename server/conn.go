package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

var errHandshakeTimeout = fmt.Errorf("server handshake: %w", context.DeadlineExceeded)

func (s *Server) accept(l boundListener) {
	for s.ctx.Err() == nil {
		link, err := l.Accept(s.ctx)
		if err != nil {
			s.mu.Lock()
			if s.ctx.Err() == nil {
				s.serveErr = err
				s.cancel()
			}
			s.mu.Unlock()
			return
		}
		s.stats.accepted.Add(1)
		select {
		case s.slots <- struct{}{}:
			s.workers.Go(func() { s.handleConn(link, l.scheme) })
		default:
			s.stats.rejected.Add(1)
			link.Close()
		}
	}
}

// 链路握手和认证或恢复共用一个名额。释放后再同步通知业务，回调返回前不读下一帧。
func (s *Server) handleConn(conn protocol.Link, scheme transport.Scheme) {
	defer conn.Close()
	ctx, cancel := context.WithTimeoutCause(s.ctx, s.config.limits.HandshakeTimeout, errHandshakeTimeout)
	result, err := s.handshake(ctx, conn, scheme)
	cancel()
	<-s.slots
	if err != nil {
		// 握手超时和停机可能相继发生，按首先触发取消的原因计数。
		if context.Cause(ctx) == errHandshakeTimeout {
			s.stats.handshakeTimeouts.Add(1)
		}
		return
	}
	if result.notify != nil {
		result.notify()
	}
	s.readLoop(result.link, result.sess)
}

func (s *Server) readLoop(conn protocol.Link, sess *intsession.SessionImpl) {
	for s.ctx.Err() == nil && sess.State() == session.StateConnected {
		packet, err := protocol.Read(s.ctx, conn)
		if err != nil {
			if errors.Is(err, session.ProtocolError) || s.config.limits.ReconnectTimeout == 0 {
				sess.CloseConn(conn)
			} else {
				sess.Disconnect(conn)
			}
			return
		}
		if err := sess.HandlePacket(conn, packet); err != nil {
			sess.CloseConn(conn)
			return
		}
	}
}
