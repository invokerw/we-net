// Package secure performs plaintext and Noise NK link handshakes and binds
// Noise's two directional cipher states to the link for their entire lifetime.
package secure

import (
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"
	"net"
	"sync/atomic"

	"github.com/flynn/noise"

	"github.com/invokerw/we-net/session"
)

const prologue = "we-net/2"
const tagSize = 16
const maxRecordSize = 1<<16 - 1

// RecordLink carries ordered records, one complete record per read or write.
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
	link                RecordLink
	tx, rx              *noise.CipherState
	closed              atomic.Bool
	RequestsCredentials bool
}

// Client takes ownership of link and authenticates the peer's pinned X25519 key.
func Client(ctx context.Context, link RecordLink, pinned *ecdh.PublicKey) (*Conn, error) {
	if pinned == nil || pinned.Curve() != ecdh.X25519() {
		link.Close()
		return nil, ErrHandshake
	}
	return handshake(ctx, link, noise.Config{Initiator: true, PeerStatic: pinned.Bytes()}, false)
}

func Server(ctx context.Context, link RecordLink, key *ecdh.PrivateKey, requestCredentials bool) (*Conn, error) {
	if key == nil || key.Curve() != ecdh.X25519() {
		link.Close()
		return nil, ErrHandshake
	}
	return handshake(ctx, link, noise.Config{StaticKeypair: noise.DHKey{Private: key.Bytes(), Public: key.PublicKey().Bytes()}}, requestCredentials)
}

func handshake(ctx context.Context, link RecordLink, cfg noise.Config, requestCredentials bool) (_ *Conn, err error) {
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
	if cfg.Initiator {
		return initiateNoise(ctx, link, hs)
	}
	return respondNoise(ctx, link, hs, requestCredentials)
}

func initiateNoise(ctx context.Context, link RecordLink, hs *noise.HandshakeState) (*Conn, error) {
	hello, _, _, err := hs.WriteMessage(nil, nil)
	if err != nil {
		return nil, ErrHandshake
	}
	if err := link.WriteRecord(ctx, hello); err != nil {
		return nil, err
	}
	reply, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	switch string(reply) {
	case plaintextOnly:
		return nil, fmt.Errorf("%w: server uses plaintext", session.EncryptionMismatch)
	case noiseRequired:
		return nil, fmt.Errorf("%w: Noise handshake rejected with the configured public key", session.EncryptionMismatch)
	}
	if len(reply) != noiseHelloSize && len(reply) != noiseHelloSize+1 {
		return nil, ErrHandshake
	}
	payload, tx, rx, err := hs.ReadMessage(nil, reply)
	if err != nil {
		return nil, ErrHandshake
	}
	if len(payload) == 1 && payload[0] != 0 {
		return nil, session.ProtocolError
	}
	return &Conn{link: link, tx: tx, rx: rx, RequestsCredentials: len(payload) == 0}, nil
}

func respondNoise(ctx context.Context, link RecordLink, hs *noise.HandshakeState, requestCredentials bool) (*Conn, error) {
	hello, err := link.ReadRecord(ctx)
	if err != nil {
		return nil, err
	}
	if string(hello) == plaintextClientHello {
		RejectRecord(ctx, link, []byte(noiseRequired))
		return nil, session.EncryptionMismatch
	}
	if len(hello) != noiseHelloSize {
		return nil, ErrHandshake
	}
	if _, _, _, err := hs.ReadMessage(nil, hello); err != nil {
		RejectRecord(ctx, link, []byte(noiseRequired))
		return nil, ErrHandshake
	}
	var payload []byte
	if !requestCredentials {
		payload = []byte{0}
	}
	reply, rx, tx, err := hs.WriteMessage(nil, payload)
	if err != nil {
		return nil, ErrHandshake
	}
	if err := link.WriteRecord(ctx, reply); err != nil {
		return nil, err
	}
	return &Conn{link: link, tx: tx, rx: rx}, nil
}

func (c *Conn) Close() error { c.closed.Store(true); return c.link.Close() }

// WriteRecord encrypts a frame and consumes one nonce. Any subsequent uncertainty terminates the binding.
func (c *Conn) WriteRecord(ctx context.Context, frame []byte) error {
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

func (c *Conn) ReadRecord(ctx context.Context) ([]byte, error) {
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
