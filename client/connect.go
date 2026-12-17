package client

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
)

// A logicalSession owns the client state from the first dial through all recoveries.
// Closing ready publishes the Connect result. Closing done completes cleanup.
type logicalSession struct {
	cancel      context.CancelFunc
	ready, done chan struct{}
	result      session.Session
	err         error

	security secure.ClientPolicy // persists across all retries of this session

	// OPEN_OK supplies a provisional ID until the first binding commits.
	offer    protocol.Offer
	engine   *protocol.Engine
	token    [32]byte
	epoch    uint64
	events   *protocol.Dispatcher
	notified <-chan struct{}
	base     time.Duration
}

// Connect waits for the initial handshake. Concurrent callers share a session.
// The first caller's context bounds the handshake. Other callers can cancel
// their own wait independently. After a session ends, Connect starts a new
// session at the same endpoint. Application login is handled separately by
// the caller. Connect may return before OnOpen runs.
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
		if c.driver == nil {
			c.mu.Unlock()
			return nil, errors.New("client: call New before Connect")
		}
		var discard context.CancelFunc
		if c.current == nil {
			// WithCancel can call back into the client through the parent
			// context. Recheck both Close and competing Connect calls afterward.
			c.mu.Unlock()
			initial, cancel := context.WithCancel(ctx)
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				cancel()
				return nil, net.ErrClosed
			}
			if c.current == nil {
				l := &logicalSession{security: c.security, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}), base: c.policy.Initial}
				c.current = l
				c.mu.Unlock()
				return c.start(initial, l)
			}
			discard = cancel
		}
		l := c.current
		closed := l.result != nil && l.engine.State() == session.StateClosed
		c.mu.Unlock()
		if discard != nil {
			discard()
		}
		if closed {
			select {
			case <-l.done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		select {
		case <-l.ready:
			return l.result, l.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (c *Client) start(ctx context.Context, l *logicalSession) (session.Session, error) {
	err := c.dialWithRetry(ctx, l, false)
	// A lost READY_OK leaves the server's commit uncertain. Only an explicit
	// RESUME rejection during this initial Connect permits a fresh OPEN.
	for err == errResumeGone {
		l.engine.Stop(session.SessionGone)
		l.events.Discard()
		c.mu.Lock()
		l.engine, l.events, l.notified = nil, nil, nil
		l.offer, l.token, l.epoch = protocol.Offer{}, [32]byte{}, 0
		c.mu.Unlock()
		// Keep the original caller's context, gateway pin and backoff. The
		// rejected SID's grace deadline ended with the previous dial loop.
		err = c.dialWithRetry(ctx, l, true)
	}
	if err == nil {
		select {
		case <-l.notified:
		case <-ctx.Done():
		}
	}
	c.mu.Lock()
	switch {
	case c.closed:
		err = net.ErrClosed
	case ctx.Err() != nil:
		err = ctx.Err()
	case err == nil:
		if status := l.engine.Status(); status.State == session.StateClosed {
			err = status.Reason
		}
	}
	cancel := l.cancel
	l.cancel = nil
	if err == nil {
		l.result = l.engine.Session()
		close(l.ready)
		go l.events.Run(l.result, c.handler)
		go c.maintain(l)
	}
	c.mu.Unlock()
	cancel()
	if err != nil {
		c.finish(l, err)
	}
	return l.result, err
}

func (c *Client) maintain(l *logicalSession) {
	for {
		status := l.engine.Status()
		switch status.State {
		case session.StateClosed:
			c.finish(l, status.Reason)
			return
		case session.StateActive, session.StateRecovering:
			<-status.Changed
		default:
			short := status.Offline.Sub(status.ActiveSince) < c.policy.StableAfter
			if !short {
				l.base = c.policy.Initial
			}
			if err := c.dialWithRetry(l.engine.Lifetime(), l, short); err != nil {
				c.finish(l, err)
				return
			}
		}
	}
}

func (c *Client) finish(l *logicalSession, err error) {
	if l.engine != nil {
		var reason session.Reason
		if !errors.As(err, &reason) {
			reason = session.Normal
		}
		l.engine.End(context.Background(), reason)
		if l.result == nil {
			l.events.Discard()
		}
		l.token = [32]byte{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.engine != nil {
		s := l.engine.Stats()
		c.totals.Retransmits += s.Retransmits
		c.totals.Duplicates += s.Duplicates
	}
	c.current = nil
	if l.result == nil {
		l.err = err
		close(l.ready)
	}
	close(l.done)
}

// Close permanently closes the client. It cancels a pending Connect or drains
// the published session before waiting for its recovery loop to exit.
// If Session.Close returns ErrWouldBlock on disconnect or during recovery,
// Close returns it immediately and the client finishes closing under ctx.
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	l := c.current
	if l == nil {
		c.mu.Unlock()
		return nil
	}
	cancel, result := l.cancel, l.result
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if result != nil {
		drainErr := result.Close(ctx)
		if drainErr == session.ErrWouldBlock {
			// Replay still needs this caller to return before it can drain.
			return drainErr
		}
		joinErr := l.engine.WaitForClose(ctx, l.done)
		if drainErr != nil {
			return drainErr
		}
		return joinErr
	}
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.totals
	if l := c.current; l != nil && l.engine != nil {
		live := l.engine.Stats()
		s.Retransmits += live.Retransmits
		s.Duplicates += live.Duplicates
		s.SendBufBytes = live.SendBufBytes
		s.RecvBufBytes = live.RecvBufBytes
		s.RTT = live.RTT
	}
	return s
}
