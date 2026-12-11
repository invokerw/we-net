package client

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/session"
)

type identity struct {
	engine   *protocol.Engine
	token    [32]byte
	epoch    uint64
	grace    time.Duration
	notified chan struct{}
}

// One worker owns the candidate and retry state. Closing ready publishes the
// first Connect result to all concurrent callers. done covers later recovery.
type login struct {
	life        context.Context
	cancel      context.CancelFunc
	ready, done chan struct{}
	result      session.Session
	err         error
	id          *identity
	preferred   int
	base        time.Duration
}

// Connect waits for the initial handshake and returns the session shared by
// subsequent reconnects. Concurrent calls join the same login. If
// every endpoint rejects the encryption settings, the error matches
// session.EncryptionMismatch. Rejected credentials match session.AuthDenied.
func (c *Client) Connect(ctx context.Context) (session.Session, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, net.ErrClosed
		}
		if c.registry == nil {
			c.mu.Unlock()
			return nil, errors.New("client: call New before Connect")
		}
		l := c.current
		if l != nil && c.engine != nil && c.engine.State() == session.StateClosed {
			c.mu.Unlock()
			select {
			case <-l.done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if l == nil {
			life, cancel := context.WithCancel(context.Background())
			l = &login{life: life, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}), preferred: c.preferred, base: c.policy.Initial}
			c.current = l
			go c.run(ctx, l)
			c.mu.Unlock()
			// The caller that started the worker owns the initial deadline. Waiting
			// for its published result makes cancellation and handoff unambiguous.
			<-l.ready
			return l.result, l.err
		}
		c.mu.Unlock()
		select {
		case <-l.ready:
			return l.result, l.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Client) run(initial context.Context, l *login) {
	ctx, cancel := context.WithCancel(initial)
	stop := context.AfterFunc(l.life, cancel)
	err := c.connectRound(ctx, l, false, false)
	stop()
	cancel()
	c.mu.Lock()
	if c.closed {
		err = net.ErrClosed
	} else if initial.Err() != nil {
		err = initial.Err()
	}
	if err == nil {
		l.result = l.id.engine.Session()
		go l.id.engine.RunHandler(c.handler, c.handler.OnOpen)
		close(l.ready)
	}
	c.mu.Unlock()
	if err == nil {
		for {
			status := l.id.engine.Status()
			if status.State == session.StateClosed {
				err = status.Reason
				break
			}
			if status.State == session.StateActive {
				select {
				case <-status.Changed:
					continue
				case <-l.life.Done():
					err = net.ErrClosed
				}
				break
			}
			short := status.Offline.Sub(status.ActiveSince) < c.policy.StableAfter
			if !short {
				l.base = c.policy.Initial
			}
			err = c.connectRound(l.life, l, true, short)
			if err != nil {
				break
			}
		}
	}
	reason := session.Normal
	var r session.Reason
	if errors.As(err, &r) {
		reason = r
	}
	if l.id != nil {
		l.id.engine.End(context.Background(), reason)
		reason = l.id.engine.Status().Reason
	}
	c.mu.Lock()
	if reason == session.Shutdown {
		c.preferred = (l.preferred + 1) % len(c.endpoints)
	}
	c.forgetLocked(l)
	c.current = nil
	l.cancel()
	if l.result == nil {
		l.err = err
		close(l.ready)
	}
	close(l.done)
	c.mu.Unlock()
}

func (c *Client) forgetLocked(l *login) {
	if l.id != nil {
		if l.result == nil {
			l.id.engine.DiscardHandler()
		}
		s := l.id.engine.Stats()
		c.totals.Retransmits += s.Retransmits
		c.totals.Duplicates += s.Duplicates
		l.id.token = [32]byte{}
		l.id = nil
		c.engine = nil
	}
}

func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	l, e := c.current, c.engine
	published := l != nil && l.result != nil
	if l != nil && !published {
		l.cancel()
	}
	c.mu.Unlock()
	if published {
		drainErr := e.Session().Close(ctx)
		joinErr := e.WaitForClose(ctx, l.done)
		if drainErr != nil {
			return drainErr
		}
		return joinErr
	}
	if l != nil {
		select {
		case <-l.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.totals
	if c.engine != nil {
		live := c.engine.Stats()
		s.Retransmits += live.Retransmits
		s.Duplicates += live.Duplicates
		s.SendBufBytes = live.SendBufBytes
		s.RecvBufBytes = live.RecvBufBytes
		s.RTT = live.RTT
	}
	return s
}
