// Package secure authenticates a fresh physical link using Noise NK and binds
// the two directional cipher states to that link for their entire lifetime.
package secure

import (
	"context"
	"crypto/ecdh"
	"errors"
	"net"
	"sync/atomic"

	"github.com/flynn/noise"

	"github.com/invokerw/we-net/session"
)

const prologue = "we-net/1"
const tagSize = 16
const maxRecordSize = 1<<16 - 1

// RecordLink is the ordered record I/O required by the cipher states.
// ReadRecord transfers ownership of the record to the reader.
type RecordLink interface {
	ReadRecord(context.Context) ([]byte, error)
	WriteRecord(context.Context, []byte) error
	Close() error
}

var suite = noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashSHA256)
var (
	ErrHandshake      = errors.New("secure: invalid Noise handshake")
	ErrAuthentication = errors.New("secure: record authentication failed")
	ErrRekey          = errors.New("secure: fresh handshake required")
)

type Conn struct {
	link   RecordLink
	tx, rx *noise.CipherState
	closed atomic.Bool
}

// Client takes ownership of link and authenticates the peer's pinned X25519 key.
func Client(ctx context.Context, link RecordLink, pinned *ecdh.PublicKey) (*Conn, error) {
	if pinned == nil || pinned.Curve() != ecdh.X25519() {
		link.Close()
		return nil, ErrHandshake
	}
	return handshake(ctx, link, noise.Config{Initiator: true, PeerStatic: pinned.Bytes()})
}

func Server(ctx context.Context, link RecordLink, key *ecdh.PrivateKey) (*Conn, error) {
	if key == nil || key.Curve() != ecdh.X25519() {
		link.Close()
		return nil, ErrHandshake
	}
	return handshake(ctx, link, noise.Config{StaticKeypair: noise.DHKey{Private: key.Bytes(), Public: key.PublicKey().Bytes()}})
}

func handshake(ctx context.Context, link RecordLink, cfg noise.Config) (_ *Conn, err error) {
	defer func() {
		if err != nil {
			link.Close()
		}
	}()
	cfg.CipherSuite = suite
	cfg.Pattern = noise.HandshakeNK
	cfg.Prologue = []byte(prologue)
	hs, err := noise.NewHandshakeState(cfg)
	if err != nil {
		return nil, ErrHandshake
	}
	var c2s, s2c *noise.CipherState
	for step := 0; step < 2; step++ {
		if cfg.Initiator == (step == 0) {
			var msg []byte
			msg, c2s, s2c, err = hs.WriteMessage(nil, nil)
			if err != nil {
				return nil, ErrHandshake
			}
			if err = link.WriteRecord(ctx, msg); err != nil {
				return nil, err
			}
		} else {
			msg, err := link.ReadRecord(ctx)
			if err != nil {
				return nil, err
			}
			if len(msg) != 32+tagSize {
				return nil, ErrHandshake
			}
			var payload []byte
			payload, c2s, s2c, err = hs.ReadMessage(nil, msg)
			if err != nil || len(payload) != 0 {
				return nil, ErrHandshake
			}
		}
	}
	if cfg.Initiator {
		return &Conn{link: link, tx: c2s, rx: s2c}, nil
	}
	return &Conn{link: link, tx: s2c, rx: c2s}, nil
}

func (c *Conn) Close() error { c.closed.Store(true); return c.link.Close() }

// WriteFrame consumes one nonce. Any subsequent uncertainty terminates the binding.
func (c *Conn) WriteFrame(ctx context.Context, frame []byte) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(frame) > maxRecordSize-tagSize {
		c.Close()
		return session.ErrTooLarge
	}
	if c.tx.Nonce() >= noise.MaxNonce-1 {
		c.Close()
		return ErrRekey
	}
	record, err := c.tx.Encrypt(nil, nil, frame)
	if err == nil {
		err = c.link.WriteRecord(ctx, record)
	}
	if err != nil {
		c.Close()
	}
	return err
}

func (c *Conn) ReadFrame(ctx context.Context) ([]byte, error) {
	if c.closed.Load() {
		return nil, net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.rx.Nonce() >= noise.MaxNonce-1 {
		c.Close()
		return nil, ErrRekey
	}
	record, err := c.link.ReadRecord(ctx)
	if err != nil {
		c.Close()
		return nil, err
	}
	if len(record) < tagSize || len(record) > maxRecordSize {
		c.Close()
		return nil, ErrAuthentication
	}
	// The input record is owned by this reader. Reuse it for plaintext so
	// concurrent links need no separate decryption buffer.
	frame, err := c.rx.Decrypt(record[:0], nil, record)
	if err != nil {
		c.Close()
		return nil, ErrAuthentication
	}
	return frame, nil
}
