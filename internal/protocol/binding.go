// Package protocol exchanges we-net frames on ordered physical links.
package protocol

import (
	"context"
	"slices"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// Binding owns a physical link and allows one reader and one writer.
type Binding struct {
	channel secure.RecordLink
	Offer
}

// Offer is authenticated on encrypted links. The version is fixed by the
// handshake header. WSS also binds the session to an outer TLS transport.
type Offer struct {
	secure.Hello
	WSS bool
}

// DataCodec uses the server's HELLO settings for both directions.
func (o Offer) DataCodec() (*wire.DataCodec, error) {
	codec, err := wire.NewDataCodec(int(o.MaxPlain), wire.Compression(o.Compression))
	if err != nil {
		return nil, session.Incompatible
	}
	return codec, nil
}

// CheckResume runs before the client presents its token and before the server reserves a link.
func (o Offer) CheckResume(next Offer) error {
	if o.Encrypted != next.Encrypted || o.WSS != next.WSS {
		return session.EncryptionMismatch
	}
	if o.Hello != next.Hello {
		return session.Incompatible
	}
	return nil
}

func ClientBinding(ctx context.Context, link transport.Link, scheme string, policy *secure.ClientPolicy) (*Binding, error) {
	if scheme == transport.SchemeKCP {
		if err := secure.WriteStart(ctx, link); err != nil {
			link.Close()
			return nil, err
		}
	}
	channel, h, err := policy.Handshake(ctx, link)
	if err != nil {
		link.Close()
		return nil, err
	}
	return &Binding{channel: channel, Hello: h, WSS: scheme == transport.SchemeWSS}, nil
}

func ServerBinding(ctx context.Context, link transport.Link, scheme string, pool *secure.KeyPool, h secure.Hello) (*Binding, error) {
	if scheme == transport.SchemeKCP {
		if err := secure.ReadStart(ctx, link); err != nil {
			link.Close()
			return nil, err
		}
	}
	h.Encrypted = pool != nil
	channel, err := secure.Server(ctx, link, pool, h)
	if err != nil {
		link.Close()
		return nil, err
	}
	return &Binding{channel: channel, Hello: h, WSS: scheme == transport.SchemeWSS}, nil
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
		if slices.Contains(expected, f.Kind) {
			return f, nil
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
	case wire.ACK, wire.Ping, wire.Pong, wire.Close, wire.ResumeDone:
		return ActiveFrame{Control: f}, nil
	default:
		return ActiveFrame{}, wire.ErrInvalidFrame
	}
}
