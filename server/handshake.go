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
	// 旧链路或握手补发期间发生接收溢出都会使恢复令牌失效。
	// ReceiveQueueFull 只能用于活动链路上的 CLOSE。
	if reason == session.ReceiveQueueFull {
		reason = session.SessionGone
	}
	s.logger.DebugContext(ctx, "candidate rejected", "reason", reason.Error())
	b.Reject(ctx, reason)
}

// handshake 完成链路协商和 OPEN 或 RESUME 握手。写完 READY_OK 后才提交绑定。
// 提交前失败则撤销预留、释放名额并关闭链路。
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
			s.sessions.abandon(cand)
		}
	}()
	if err := b.WriteControl(ctx, reply); err != nil {
		return
	}
	if resuming {
		if err := cand.prepared.Replay(ctx, b); err != nil {
			// 客户端收到 RESUME_OK 后可能发现上行历史不足，直接结束本轮握手。
			if err != session.CursorMismatch {
				s.rejectCandidate(ctx, b, err)
			}
			return
		}
	}
	ready, err := b.ReadCandidate(ctx, wire.Ready, wire.Reject)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	if resuming && ready.Kind == wire.Reject && ready.Reason == session.CursorMismatch {
		return
	}
	if ready.Kind != wire.Ready || ready.Epoch != reply.Epoch || ready.Ack != reply.TxTried {
		s.rejectCandidate(ctx, b, session.ProtocolError)
		return
	}
	if err := s.sessions.beginReadyOK(ctx, cand); err != nil {
		s.rejectCandidate(ctx, b, err)
		return
	}
	ok := wire.Control{Kind: wire.ReadyOK, Epoch: reply.Epoch, Ack: req.TxTried}
	if err := b.WriteControl(ctx, ok); err != nil {
		return
	}
	// 对端可能已经开始收发活动帧，此后不能再发送 REJECT。
	committed = s.sessions.commit(cand, b, link.finishHandshake) == nil
}
