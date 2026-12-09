// Package protocol exchanges authenticated we-net frames on one physical link.
package protocol

import (
	"context"
	"crypto/ecdh"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// Binding owns a freshly authenticated link. It allows one reader and one writer.
type Binding struct{ channel *secure.Conn }

func ClientBinding(ctx context.Context, link transport.Link, key *ecdh.PublicKey) (*Binding, error) {
	c, err := secure.Client(ctx, link, key)
	if err != nil {
		return nil, err
	}
	return &Binding{c}, nil
}

func ServerBinding(ctx context.Context, link transport.Link, key *ecdh.PrivateKey) (*Binding, error) {
	c, err := secure.Server(ctx, link, key)
	if err != nil {
		return nil, err
	}
	return &Binding{c}, nil
}

func (b *Binding) Close() error { return b.channel.Close() }
func (b *Binding) WriteControl(ctx context.Context, f wire.Control) error {
	p, err := f.AppendFrame(nil)
	if err != nil {
		return err
	}
	return b.channel.WriteFrame(ctx, p)
}

// Reject finishes the candidate exchange. Queued transports need time to put
// the terminal record on the wire. Stream peers normally close immediately.
func (b *Binding) Reject(ctx context.Context, reason session.Reason) {
	if err := b.WriteControl(ctx, wire.Control{Kind: wire.Reject, Reason: reason}); err != nil {
		return
	}
	drain, cancel := context.WithTimeout(ctx, closeGrace)
	defer cancel()
	_, _ = b.channel.ReadFrame(drain)
}

func (b *Binding) WriteData(ctx context.Context, body wire.DataBody, seq, ack uint64) error {
	p, err := body.AppendFrame(nil, seq, ack)
	if err != nil {
		return err
	}
	return b.channel.WriteFrame(ctx, p)
}

// ReadCandidate accepts only the listed handshake kinds. The client can include REJECT.
// The first server read can allow both OPEN and RESUME. No watermarks are published on error.
func (b *Binding) ReadCandidate(ctx context.Context, expected ...wire.Kind) (wire.Control, error) {
	p, err := b.channel.ReadFrame(ctx)
	if err != nil {
		return wire.Control{}, err
	}
	f, err := wire.DecodeControl(p)
	if err != nil {
		return wire.Control{}, err
	}
	if f.Kind >= wire.Open && f.Kind <= wire.Reject {
		for _, k := range expected {
			if f.Kind == k {
				return f, nil
			}
		}
	}
	return wire.Control{}, wire.ErrInvalidFrame
}

// ActiveFrame uses Control.Kind and Control.Ack for all kinds. DATA also owns Message.
type ActiveFrame struct {
	Control wire.Control
	Message session.Received
}

func (b *Binding) ReadActive(ctx context.Context, c *wire.DataCodec) (ActiveFrame, error) {
	p, err := b.channel.ReadFrame(ctx)
	if err != nil {
		return ActiveFrame{}, err
	}
	if len(p) == 0 {
		return ActiveFrame{}, wire.ErrInvalidFrame
	}
	if wire.Kind(p[0]) == wire.Data {
		if c == nil {
			return ActiveFrame{}, wire.ErrInvalidFrame
		}
		msg, ack, err := c.Decode(p)
		if err != nil {
			return ActiveFrame{}, err
		}
		return ActiveFrame{Control: wire.Control{Kind: wire.Data, Ack: ack}, Message: msg}, nil
	}
	f, err := wire.DecodeControl(p)
	if err != nil {
		return ActiveFrame{}, err
	}
	switch f.Kind {
	case wire.ACK, wire.Ping, wire.Pong, wire.Close:
		return ActiveFrame{Control: f}, nil
	default:
		return ActiveFrame{}, wire.ErrInvalidFrame
	}
}
