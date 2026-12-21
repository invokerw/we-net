package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/invokerw/we-net/session"
)

// backoff 在 base 的一半到 base 之间随机等待，错开并发重连。
// 下一轮的退避基准翻倍，直到达到策略上限。
func (c *Client) backoff(ctx context.Context, l *logicalSession, base time.Duration) {
	half := base / 2
	timer := time.NewTimer(half + time.Duration(rand.Int64N(int64(base-half)+1)))
	defer timer.Stop()
	l.base += min(l.base, c.policy.Maximum-l.base)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// dialWithRetry 遇到网络错误、Busy 或 Incompatible 时退避重试，其他会话原因码直接返回。
// delay 决定首次拨号前是否退避。每次断线期间的所有退避和握手尝试共用一个截止时间。
// 首次 OPEN 在收到 OPEN_OK 之前不受恢复宽限期限制。
func (c *Client) dialWithRetry(ctx context.Context, l *logicalSession, delay bool) error {
	var cancel context.CancelFunc
	for {
		base := l.base
		if l.engine != nil && cancel == nil {
			if l.offer.GraceMS == 0 {
				return session.SessionGone
			}
			deadline := l.engine.Status().Offline.Add(time.Duration(l.offer.GraceMS) * time.Millisecond)
			ctx, cancel = context.WithDeadlineCause(ctx, deadline, session.SessionGone)
			defer cancel()
			// 至少留出一半的剩余时间给首次 RESUME。
			// 后续失败按正常策略退避，截止时间不变。
			end, _ := ctx.Deadline()
			base = min(base, max(0, time.Until(end)/2))
		}
		if delay {
			c.backoff(ctx, l, base)
		}
		if err := context.Cause(ctx); err != nil {
			return err
		}
		err := c.attempt(ctx, l)
		if err == nil {
			return nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		var reason session.Reason
		if errors.As(err, &reason) && reason != session.Busy && reason != session.Incompatible {
			return err
		}
		delay = true
	}
}
