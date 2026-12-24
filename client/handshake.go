package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

const attemptTimeout = 5 * time.Second

// 区分服务端明确拒绝 RESUME 和本地宽限期到期这两种情况。
var errResumeGone = fmt.Errorf("client: RESUME rejected: %w", session.SessionGone)

// response 读取预期应答或 REJECT。若服务端以 SessionGone 拒绝恢复，则返回 errResumeGone。
func response(ctx context.Context, b *protocol.Binding, expected wire.Kind, resuming bool) (wire.Control, error) {
	f, err := b.ReadCandidate(ctx, expected, wire.Reject)
	if errors.Is(err, wire.ErrInvalidFrame) {
		return f, session.ProtocolError
	}
	if err != nil {
		return f, err
	}
	if f.Kind == wire.Reject {
		if resuming && f.Reason == session.SessionGone {
			return f, errResumeGone
		}
		return f, f.Reason
	}
	return f, nil
}

// attempt 执行一次拨号和握手，两阶段分别计时。校验 READY_OK 后才把链路交给引擎，
// 提交前出错则关闭候选链路，保留原会话的收发进度。
func (c *Client) attempt(ctx context.Context, l *logicalSession) (err error) {
	resuming := l.engine != nil
	c.mu.Lock()
	c.totals.DialAttempts++
	c.mu.Unlock()
	c.logger.DebugContext(ctx, "dialing endpoint", "scheme", c.driver.Scheme(), "resume", resuming)
	dial, cancel := context.WithTimeout(ctx, attemptTimeout)
	link, err := c.driver.Dial(dial, c.endpoint)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			link.Close()
			if !resuming && l.engine != nil {
				// OPEN_OK 之后的失败可能已经在服务端生效，首次从这里计算宽限期。
				l.engine.Detach()
			}
		}
	}()
	handshake, stop := context.WithTimeout(ctx, attemptTimeout)
	defer stop()
	b, err := protocol.ClientBinding(handshake, link, c.driver.Scheme(), &l.security)
	if err != nil {
		return err
	}
	var peer wire.Control
	if !resuming {
		peer, err = c.open(handshake, b, l)
	} else {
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
		peer, err = l.resume(handshake, b)
	}
	if err != nil {
		return err
	}
	remote := protocol.Cursors{Rx: peer.Ack, TxAck: peer.TxAck, TxTried: peer.TxTried}
	prepared, err := l.engine.Reserve(peer.Epoch, remote)
	if err != nil {
		if resuming && errors.Is(err, session.CursorMismatch) {
			b.Reject(handshake, session.CursorMismatch)
		}
		return err
	}
	if resuming {
		if err = prepared.Replay(handshake, b); err != nil {
			if errors.Is(err, wire.ErrInvalidFrame) {
				return session.ProtocolError
			}
			return err
		}
	}
	if err = prepared.CheckReady(); err != nil {
		if err == session.CursorMismatch {
			b.Reject(handshake, session.CursorMismatch)
		}
		return err
	}
	ready := wire.Control{Kind: wire.Ready, Epoch: peer.Epoch, Ack: peer.TxTried}
	if err = b.WriteControl(handshake, ready); err != nil {
		return err
	}
	ok, err := response(handshake, b, wire.ReadyOK, resuming)
	if err != nil {
		return err
	}
	if ok.Epoch != peer.Epoch || ok.Ack != prepared.Local.TxTried {
		return session.ProtocolError
	}
	if err = handshake.Err(); err != nil {
		return err
	}
	// Commit 会唤醒业务读写并安排链路事件通知。
	// 提交绑定、更新统计和 Stats 读取绑定快照共用同一把锁。
	c.mu.Lock()
	defer c.mu.Unlock()
	err = l.engine.Commit(b, prepared)
	if resuming && err == nil {
		c.totals.ResumeSuccesses++
	}
	return err
}

// open 收到 OPEN_OK 后先保存会话标识和令牌，便于 READY 的结果不确定时发起恢复。
func (c *Client) open(ctx context.Context, b *protocol.Binding, l *logicalSession) (wire.Control, error) {
	codec, err := b.Offer.DataCodec()
	if err != nil {
		return wire.Control{}, err
	}
	if err := b.WriteControl(ctx, wire.Control{Kind: wire.Open}); err != nil {
		return wire.Control{}, err
	}
	ok, err := response(ctx, b, wire.OpenOK, false)
	if err != nil {
		return ok, err
	}
	e, err := protocol.NewEngine(ok.SID, c.limits, codec)
	if err != nil {
		return ok, err
	}
	e.SetLogger(c.logger)
	l.token = ok.Token
	l.offer = b.Offer
	l.events = e.Subscribe(nil)
	l.notified = l.events.Started()
	c.mu.Lock()
	l.engine = e
	c.mu.Unlock()
	return ok, nil
}

// resume 用本端游标请求恢复。Reserve 统一校验对端游标和绑定代次。
func (l *logicalSession) resume(ctx context.Context, b *protocol.Binding) (wire.Control, error) {
	cur := l.engine.Cursors()
	req := wire.Control{Kind: wire.Resume, SID: l.engine.ID(), Token: l.token, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}
	if err := b.WriteControl(ctx, req); err != nil {
		return wire.Control{}, err
	}
	return response(ctx, b, wire.ResumeOK, true)
}
