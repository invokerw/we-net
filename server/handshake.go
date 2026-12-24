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

// handshake 完成链路协商。读取首帧后，所选流程负责应答、提交和撤销预留。
func (s *Server) handshake(ctx context.Context, cancel context.CancelFunc, link *admittedLink, scheme string) {
	committed := false
	defer func() {
		if !committed {
			link.finishHandshake()
			link.Close()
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
	switch req.MsgID {
	case wire.Open:
		committed = s.open(ctx, b, link.finishHandshake)
	case wire.Resume:
		committed = s.resume(ctx, cancel, b, req, link.finishHandshake)
	}
}
