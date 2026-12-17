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

// Distinguish an explicit RESUME rejection from a local grace deadline.
var errResumeGone = fmt.Errorf("client: RESUME rejected: %w", session.SessionGone)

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
			if l.engine != nil {
				l.engine.Abandon(err)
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
	ready := l.engine.Ready(wire.Ready, peer.Epoch)
	if err = b.WriteControl(handshake, ready); err != nil {
		return err
	}
	ok, err := response(handshake, b, wire.ReadyOK, resuming)
	if err != nil {
		return err
	}
	if ok.Epoch != peer.Epoch || ok.Ack != peer.Ack || ok.ReplayEnd != peer.TxTried {
		return session.ProtocolError
	}
	if err = handshake.Err(); err != nil {
		return err
	}
	// Commit wakes application I/O and schedules the link notification. Publish
	// the outcome under the same lock that Stats uses to snapshot the binding.
	c.mu.Lock()
	defer c.mu.Unlock()
	err = l.engine.Commit(b, ok, ready, time.Time{})
	if resuming && err == nil {
		c.totals.ResumeSuccesses++
	}
	return err
}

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
	l.token, l.epoch = ok.Token, ok.Epoch
	l.offer = b.Offer
	l.events = e.Subscribe(nil)
	l.notified = l.events.Started()
	c.mu.Lock()
	l.engine = e
	c.mu.Unlock()
	return ok, nil
}

func (l *logicalSession) resume(ctx context.Context, b *protocol.Binding) (wire.Control, error) {
	cur := l.engine.Cursors()
	req := wire.Control{Kind: wire.Resume, SID: l.engine.ID(), Token: l.token, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}
	if err := b.WriteControl(ctx, req); err != nil {
		return wire.Control{}, err
	}
	ok, err := response(ctx, b, wire.ResumeOK, true)
	if err != nil {
		return ok, err
	}
	if ok.Epoch <= l.epoch {
		return ok, session.ProtocolError
	}
	l.epoch = ok.Epoch
	_, err = l.engine.Reserve(ok)
	if errors.Is(err, session.CursorMismatch) {
		b.Reject(ctx, session.CursorMismatch)
	}
	return ok, err
}
