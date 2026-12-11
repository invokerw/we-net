package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/invokerw/we-net/session"
)

func (c *Client) backoff(ctx context.Context, l *login) error {
	half := l.base / 2
	timer := time.NewTimer(half + time.Duration(rand.Int64N(int64(l.base-half)+1)))
	defer timer.Stop()
	l.base += min(l.base, c.policy.Maximum-l.base)
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// An outstanding ID has a single offline deadline across every endpoint and
// round. The first OPEN has no offline deadline, even with a zero grace period.
func (l *login) attemptContext(parent context.Context) (context.Context, func()) {
	if l.id == nil {
		return context.WithCancel(parent)
	}
	status := l.id.engine.Status()
	ctx, cancel := context.WithDeadline(parent, status.Offline.Add(l.id.grace))
	stop := context.AfterFunc(l.id.engine.Lifetime(), cancel)
	return ctx, func() { stop(); cancel() }
}
func (l *login) terminal(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.id != nil {
		s := l.id.engine.Status()
		if s.State == session.StateClosed {
			return s.Reason
		}
		if !s.Offline.IsZero() && !time.Now().Before(s.Offline.Add(l.id.grace)) {
			return session.SessionGone
		}
	}
	return nil
}

func (c *Client) connectRound(ctx context.Context, l *login, published, delay bool) error {
	for {
		if err := l.terminal(ctx); err != nil {
			return err
		}
		if delay {
			wait, stop := l.attemptContext(ctx)
			_ = c.backoff(wait, l)
			stop()
			if err := l.terminal(ctx); err != nil {
				return err
			}
		}
		start := l.preferred
		mismatches := 0
		for offset := range len(c.endpoints) {
			index := (start + offset) % len(c.endpoints)
			attempt, stop := l.attemptContext(ctx)
			err := c.attempt(attempt, l, index)
			stop()
			if err == nil {
				l.preferred = index
				c.mu.Lock()
				c.preferred = index
				c.mu.Unlock()
				if published {
					return nil
				}
				select {
				case <-l.id.notified:
				case <-ctx.Done():
					return ctx.Err()
				}
				status := l.id.engine.Status()
				if status.State != session.StateClosed {
					return nil
				}
				err = status.Reason
			}
			if reason := l.terminal(ctx); reason != nil {
				err = reason
			}
			if errors.Is(err, session.EncryptionMismatch) {
				mismatches++
				if mismatches == len(c.endpoints) {
					return err
				}
				continue
			}
			if errors.Is(err, session.Shutdown) && !published {
				if l.id != nil {
					l.id.engine.End(context.Background(), session.Shutdown)
					c.mu.Lock()
					c.forgetLocked(l)
					c.mu.Unlock()
				}
				continue
			}
			var reason session.Reason
			if errors.As(err, &reason) && reason != session.Busy && reason != session.Incompatible {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		delay = true
	}
}
