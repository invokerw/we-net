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

// rejectCandidate 只向对端报告协议定义的拒绝原因，本地 I/O 错误交给关闭流程处理。
func (s *Server) rejectCandidate(ctx context.Context, b *protocol.Binding, err error) {
	var reason session.Reason
	if errors.Is(err, wire.ErrInvalidFrame) {
		reason = session.ProtocolError
	} else if !errors.As(err, &reason) {
		return
	}
	s.logger.DebugContext(ctx, "candidate rejected", "reason", reason.Error())
	b.Reject(ctx, reason)
}

// handshake 完成链路协商和 OPEN 或 RESUME 握手。收到匹配的 READY 后提交绑定，
// 由引擎接管链路并写出 READY_OK。提交前失败则撤销预留、释放名额并关闭链路。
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
	compression := wire.None
	if s.compression {
		compression = wire.LZ4
	}
	b, err := protocol.ServerBinding(ctx, link, scheme, s.keys, secure.Hello{
		Compression: byte(compression),
		MaxPlain:    uint32(s.limits.MaxPlain),
		GraceMS:     uint32(s.limits.GracePeriod / time.Millisecond),
	})
	if err != nil {
		return
	}
	req, err := b.ReadCandidate(ctx, wire.Open, wire.Resume)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	resuming = req.Kind == wire.Resume
	if resuming {
		s.sessions.resumeAttempted()
	}
	cand, reply, err := s.sessions.reserve(ctx, cancel, b.Offer, req)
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
	if ready.Kind != wire.Ready || ready.Epoch != reply.Epoch || ready.Ack != req.Ack || ready.ReplayEnd != req.TxTried {
		err = session.ProtocolError
		s.rejectCandidate(ctx, b, err)
		return
	}
	if err = s.sessions.commit(ctx, cand, b, ready, link.finishHandshake); err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	committed = true
}
