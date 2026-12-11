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

func (c *Client) attempt(ctx context.Context, l *login, index int) (err error) {
	endpoint := c.endpoints[index]
	driver, _ := c.registry.Lookup(endpoint)
	c.mu.Lock()
	c.totals.DialAttempts++
	if c.lastDial >= 0 && c.lastDial != index {
		c.totals.EndpointSwitches++
	}
	c.lastDial = index
	c.mu.Unlock()
	c.logger.DebugContext(ctx, "dialing endpoint", "endpoint_index", index, "resume", l.id != nil)
	dial, cancel := context.WithTimeout(ctx, attemptTimeout)
	link, err := driver.Dial(dial, endpoint)
	cancel()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			link.Close()
			if l.id != nil {
				l.id.engine.Abandon(err)
			}
		}
	}()
	handshake, stop := context.WithTimeout(ctx, attemptTimeout)
	defer stop()
	b, err := protocol.ClientBinding(handshake, link, c.key)
	if err != nil {
		return err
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
	resuming := l.id != nil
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
		peer, err = c.resume(handshake, b, l.id, credential)
	}
	if err != nil {
		return err
	}
	local := l.id.engine.Cursors()
	if err = b.WriteControl(handshake, wire.Control{Kind: wire.Ready, Epoch: peer.Epoch, Ack: local.Rx}); err != nil {
		return err
	}
	ok, err := response(handshake, b, wire.ReadyOK)
	if err != nil {
		return err
	}
	if ok.Epoch != peer.Epoch || ok.Ack != peer.Ack {
		return session.ProtocolError
	}
	if err = handshake.Err(); err != nil {
		return err
	}
	// Activate wakes application I/O and schedules the Active callback. Publish
	// the outcome under the same lock that Stats uses to snapshot the binding.
	c.mu.Lock()
	defer c.mu.Unlock()
	err = l.id.engine.Activate(b, peer.Ack)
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
	codec, err := wire.NegotiatedData(req, ok, true)
	if err != nil {
		return ok, session.ProtocolError
	}
	e, err := protocol.NewEngine(ok.SID, c.limits, codec, nil, nil)
	if err != nil {
		return ok, err
	}
	id := &identity{engine: e, token: ok.Token, epoch: ok.Epoch, grace: time.Duration(ok.GraceMS) * time.Millisecond, notified: make(chan struct{})}
	first := true
	e.Observe(func(tr protocol.Transition) {
		if c.state != nil {
			c.state(e.Session(), tr.From, tr.To, tr.Cause)
		}
		if first && tr.To == session.StateActive {
			first = false
			close(id.notified)
		}
	}, nil, nil)
	c.mu.Lock()
	l.id = id
	c.engine = e
	c.mu.Unlock()
	return ok, nil
}
func (c *Client) resume(ctx context.Context, b *protocol.Binding, id *identity, credential []byte) (wire.Control, error) {
	cur := id.engine.Cursors()
	req := wire.Control{Kind: wire.Resume, SID: id.engine.ID(), Token: id.token, Credential: credential, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}
	if err := b.WriteControl(ctx, req); err != nil {
		return wire.Control{}, err
	}
	ok, err := response(ctx, b, wire.ResumeOK)
	if err != nil {
		return ok, err
	}
	if ok.Epoch <= id.epoch {
		return ok, session.ProtocolError
	}
	id.epoch = ok.Epoch
	_, err = id.engine.Reserve(ok)
	if errors.Is(err, session.CursorMismatch) {
		b.Reject(ctx, session.CursorMismatch)
	}
	return ok, err
}
