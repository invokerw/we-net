package client

import (
	"context"
	"errors"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

const attemptTimeout = 5 * time.Second

// attempt 只负责拨号、链路协商和选择握手流程。提交成功后引擎接管链路。
func (c *Client) attempt(ctx context.Context, l *logicalSession) (err error) {
	c.mu.Lock()
	c.totals.DialAttempts++
	c.mu.Unlock()
	c.logger.DebugContext(ctx, "dialing endpoint", "scheme", c.driver.Scheme(), "resume", l.engine != nil)
	dial, cancel := context.WithTimeout(ctx, attemptTimeout)
	link, err := c.driver.Dial(dial, c.endpoint)
	cancel()
	if err != nil {
		return err
	}
	handshake, stop := context.WithTimeout(ctx, attemptTimeout)
	defer stop()
	b, err := protocol.ClientBinding(handshake, link, c.driver.Scheme(), &l.security)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			b.Close()
		}
	}()
	if l.engine == nil {
		return c.open(handshake, b, l)
	}
	return c.resume(handshake, b, l)
}

// response 读取指定应答或 REJECT。保留拒绝帧，供恢复流程区分对端拒绝和本地失败。
func response(ctx context.Context, b *protocol.Binding, expected wire.Kind) (wire.Control, error) {
	f, err := b.ReadCandidate(ctx, expected, wire.Reject)
	if errors.Is(err, wire.ErrInvalidFrame) {
		return f, session.ProtocolError
	}
	if err == nil && f.Kind == wire.Reject {
		return f, f.Reason
	}
	return f, err
}
