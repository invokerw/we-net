package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/invokerw/we-net/session"
)

func (c *Client) backoff(ctx context.Context, l *logicalSession) {
	half := l.base / 2
	timer := time.NewTimer(half + time.Duration(rand.Int64N(int64(l.base-half)+1)))
	defer timer.Stop()
	l.base += min(l.base, c.policy.Maximum-l.base)
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// Each outage has one deadline, including all backoff and handshake attempts.
// An initial OPEN has no grace deadline until it has received OPEN_OK.
func (c *Client) dialWithRetry(ctx context.Context, l *logicalSession, delay bool) error {
	var cancel context.CancelFunc
	for {
		if l.engine != nil && cancel == nil {
			deadline := l.engine.Status().Offline.Add(l.grace)
			ctx, cancel = context.WithDeadlineCause(ctx, deadline, session.SessionGone)
			defer cancel()
		}
		if delay {
			c.backoff(ctx, l)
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
