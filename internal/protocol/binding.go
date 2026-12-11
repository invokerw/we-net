// Package protocol exchanges we-net frames on ordered physical links.
package protocol

import (
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// Binding owns a link after its Noise or plaintext handshake. It allows one reader and one writer.
type Binding struct {
	channel             secure.RecordLink
	RequestsCredentials bool // from the server hello, used by the client before OPEN or RESUME
}

func ClientBinding(ctx context.Context, link transport.Link, key *ecdh.PublicKey) (*Binding, error) {
	if key == nil {
		auth, err := secure.PlaintextClient(ctx, link)
		if err != nil {
			link.Close()
			return nil, err
		}
		return &Binding{channel: link, RequestsCredentials: auth}, nil
	}
	c, err := secure.Client(ctx, link, key)
	if errors.Is(err, secure.ErrHandshake) {
		return nil, fmt.Errorf("%w: could not verify the Noise handshake with the pinned server key", session.EncryptionMismatch)
	}
	if err != nil {
		return nil, err
	}
	return &Binding{channel: c, RequestsCredentials: c.RequestsCredentials}, nil
}

func ServerBinding(ctx context.Context, link transport.Link, key *ecdh.PrivateKey, requestCredentials bool) (*Binding, error) {
	if key == nil {
		if err := secure.PlaintextServer(ctx, link, requestCredentials); err != nil {
			link.Close()
			return nil, err
		}
		return &Binding{channel: link}, nil
	}
	c, err := secure.Server(ctx, link, key, requestCredentials)
	if err != nil {
		return nil, err
	}
	return &Binding{channel: c}, nil
}

func (b *Binding) Close() error { return b.channel.Close() }
func (b *Binding) WriteControl(ctx context.Context, f wire.Control) error {
	p, err := f.AppendFrame(nil)
	if err != nil {
		return err
	}
	return b.channel.WriteRecord(ctx, p)
}

// Reject finishes the candidate exchange.
func (b *Binding) Reject(ctx context.Context, reason session.Reason) {
	record, err := (wire.Control{Kind: wire.Reject, Reason: reason}).AppendFrame(nil)
	if err == nil {
		secure.RejectRecord(ctx, b.channel, record)
	}
}

func (b *Binding) WriteData(ctx context.Context, body wire.DataBody, seq, ack uint64) error {
	p, err := body.AppendFrame(nil, seq, ack)
	if err != nil {
		return err
	}
	return b.channel.WriteRecord(ctx, p)
}

// ReadCandidate accepts only the listed handshake kinds. The client can include REJECT.
// The first server read can allow both OPEN and RESUME. No watermarks are published on error.
func (b *Binding) ReadCandidate(ctx context.Context, expected ...wire.Kind) (wire.Control, error) {
	p, err := b.channel.ReadRecord(ctx)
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
	Message wire.Received
}

func (b *Binding) ReadActive(ctx context.Context, c *wire.DataCodec) (ActiveFrame, error) {
	p, err := b.channel.ReadRecord(ctx)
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
