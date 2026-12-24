package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 首次 Connect 只有收到明确的拒绝才可另开会话。本地宽限期到期仍返回 SessionGone。
var errResumeGone = fmt.Errorf("client: RESUME rejected: %w", session.SessionGone)

func resumeResponse(ctx context.Context, b *protocol.Binding, expected wire.Kind) (wire.Control, error) {
	f, err := response(ctx, b, expected)
	if f.Kind == wire.Reject && f.Reason == session.SessionGone {
		return f, errResumeGone
	}
	return f, err
}

// resume 先核对链路参数，再提交令牌。补发和 READY 交换都计入本次恢复。
func (c *Client) resume(ctx context.Context, b *protocol.Binding, l *logicalSession) (err error) {
	if err := l.offer.CheckResume(b.Offer); err != nil {
		return err
	}
	c.mu.Lock()
	c.totals.ResumeAttempts++
	c.mu.Unlock()
	defer func() {
		if err != nil {
			c.mu.Lock()
			c.totals.ResumeFailures++
			c.mu.Unlock()
		}
	}()

	cur := l.engine.Cursors()
	req := wire.Control{Kind: wire.Resume, SID: l.engine.ID(), Token: l.token, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}
	if err := b.WriteControl(ctx, req); err != nil {
		return err
	}
	peer, err := resumeResponse(ctx, b, wire.ResumeOK)
	if err != nil {
		return err
	}
	remote := protocol.Cursors{Rx: peer.Ack, TxAck: peer.TxAck, TxTried: peer.TxTried}
	prepared, err := l.engine.ReserveResume(peer.Epoch, remote)
	if err != nil {
		if errors.Is(err, session.CursorMismatch) {
			b.Reject(ctx, session.CursorMismatch)
		}
		return err
	}
	if err := prepared.Replay(ctx, b); err != nil {
		if errors.Is(err, wire.ErrInvalidFrame) {
			return session.ProtocolError
		}
		return err
	}
	if err := prepared.CheckReady(); err != nil {
		if err == session.CursorMismatch {
			b.Reject(ctx, session.CursorMismatch)
		}
		return err
	}
	ready := wire.Control{Kind: wire.Ready, Epoch: peer.Epoch, Ack: peer.TxTried}
	if err := b.WriteControl(ctx, ready); err != nil {
		return err
	}
	ok, err := resumeResponse(ctx, b, wire.ReadyOK)
	if err != nil {
		return err
	}
	if ok.Epoch != peer.Epoch || ok.Ack != prepared.Local.TxTried {
		return session.ProtocolError
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 恢复成功计数和绑定提交对 Stats 同时可见。
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := prepared.Commit(b); err != nil {
		return err
	}
	c.totals.ResumeSuccesses++
	return nil
}
