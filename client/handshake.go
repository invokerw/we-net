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

func response(ctx context.Context, b *protocol.Binding, expected wire.Kind) (wire.Control, error) {
	f, err := b.ReadCandidate(ctx, expected, wire.Reject)
	if errors.Is(err, wire.ErrInvalidFrame) {
		return f, session.ProtocolError
	}
	if err != nil {
		return f, err
	}
	if f.Kind == wire.Reject {
		return f, f.Reason
	}
	return f, nil
}

func (c *Client) attempt(ctx context.Context, l *login) (err error) {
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
	if resuming {
		if err := l.offer.CheckResume(b.Offer, l.compression); err != nil {
			return err
		}
	}
	var credential []byte
	if b.RequestsCredentials && c.credentials != nil {
		credential, err = c.credentials(handshake)
		if handshake.Err() != nil {
			return handshake.Err()
		}
		if err != nil || len(credential) > wire.MaxCredential {
			return session.AuthDenied
		}
	}
	var peer wire.Control
	if !resuming {
		peer, err = c.open(handshake, b, l, credential)
	} else {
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
		peer, err = l.resume(handshake, b, credential)
	}
	if err != nil {
		return err
	}
	ready := l.engine.Ready(wire.Ready, peer.Epoch)
	if err = b.WriteControl(handshake, ready); err != nil {
		return err
	}
	ok, err := response(handshake, b, wire.ReadyOK)
	if err != nil {
		return err
	}
	if ok.Epoch != peer.Epoch || ok.Ack != peer.Ack || ok.ReplayEnd < peer.TxTried {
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

func (c *Client) open(ctx context.Context, b *protocol.Binding, l *login, credential []byte) (wire.Control, error) {
	req := wire.Control{Kind: wire.Open, Mask: wire.OfferedCompression(c.compression), MaxPlain: uint32(c.limits.MaxPlain), Credential: credential}
	if err := b.WriteControl(ctx, req); err != nil {
		return wire.Control{}, err
	}
	ok, err := response(ctx, b, wire.OpenOK)
	if err != nil {
		return ok, err
	}
	selected, err := wire.SelectCompression(req.Mask, wire.CompressionMask(b.CompressionMask))
	if err != nil || ok.Epoch != 1 || ok.Compression != selected || ok.MaxPlain != b.MaxPlain || ok.GraceMS != b.GraceMS {
		return ok, session.ProtocolError
	}
	codec, err := wire.NegotiatedData(req, ok, true)
	if err != nil {
		return ok, session.ProtocolError
	}
	e, err := protocol.NewEngine(ok.SID, c.limits, codec, nil, nil)
	if err != nil {
		return ok, err
	}
	l.token, l.epoch = ok.Token, ok.Epoch
	l.offer, l.compression = b.Offer, selected
	l.grace = time.Duration(ok.GraceMS) * time.Millisecond
	l.notified = make(chan struct{})
	e.Observe(func() { close(l.notified) }, nil, nil, nil)
	c.mu.Lock()
	l.engine = e
	c.mu.Unlock()
	return ok, nil
}

func (l *login) resume(ctx context.Context, b *protocol.Binding, credential []byte) (wire.Control, error) {
	cur := l.engine.Cursors()
	req := wire.Control{Kind: wire.Resume, SID: l.engine.ID(), Token: l.token, Credential: credential, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}
	if err := b.WriteControl(ctx, req); err != nil {
		return wire.Control{}, err
	}
	ok, err := response(ctx, b, wire.ResumeOK)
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
