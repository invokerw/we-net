package server

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

type Limits struct {
	session.Limits
	GlobalSendBytes    int64
	GlobalReceiveBytes int64
	DetachedBytes      int64
	DetachedSessions   int
	ConnectionsPerIP   int
	HandshakesPerIP    int
	Handshakes         int
	HandshakeTimeout   time.Duration
	AuthTimeout        time.Duration
	ControlRate        int
	ControlBurst       int
}

func DefaultLimits() Limits {
	return Limits{
		Limits:          session.DefaultLimits(),
		GlobalSendBytes: 256 << 20, GlobalReceiveBytes: 256 << 20,
		DetachedBytes: 64 << 20, DetachedSessions: 4096,
		ConnectionsPerIP: 128, HandshakesPerIP: 8, Handshakes: 256,
		HandshakeTimeout: 5 * time.Second, AuthTimeout: 2 * time.Second,
		ControlRate: 256, ControlBurst: 512,
	}
}

type encryptionConfig struct {
	enabled  *bool // nil lets WithServerKey enable encryption on its own
	signer   ed25519.PrivateKey
	poolSize int
}

func (c encryptionConfig) newKeyPool() (*secure.KeyPool, error) {
	switch {
	case c.signer != nil:
		if c.enabled != nil && !*c.enabled {
			return nil, errors.New("server: WithEncryption(false) conflicts with WithServerKey")
		}
	case c.enabled != nil && *c.enabled:
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		c.signer = key
	default:
		if c.poolSize != 0 {
			return nil, errors.New("server: WithRSAKeyPoolSize requires WithEncryption(true) or WithServerKey")
		}
		return nil, nil
	}
	return secure.NewKeyPool(c.signer, max(1, c.poolSize))
}

// WithEncryption enables or disables RSA key exchange and AES-GCM records.
// When enabled, New generates one in-memory Ed25519 identity per Server unless
// WithServerKey supplies it. Encryption is off by default.
func WithEncryption(enabled bool) Option {
	return func(s *Server) error {
		s.encryption.enabled = &enabled
		return nil
	}
}

// WithServerKey enables encryption and fixes the Ed25519 identity used to sign
// every handshake, including recovery. It conflicts with WithEncryption(false).
func WithServerKey(key ed25519.PrivateKey) Option {
	return func(s *Server) error {
		if len(key) != ed25519.PrivateKeySize {
			return errors.New("server: expected Ed25519 private key")
		}
		s.encryption.signer = key
		return nil
	}
}

// WithRSAKeyPoolSize sets how many in-memory RSA-3072 exchange keys to
// generate before serving. The default is one. Requires encryption.
func WithRSAKeyPoolSize(n int) Option {
	return func(s *Server) error {
		if n < 1 {
			return errors.New("server: expected a positive RSA key pool size")
		}
		s.encryption.poolSize = n
		return nil
	}
}

// WithAuthenticator enables player authentication on OPEN and RESUME. The
// verifier decides which credentials to accept, including an empty credential.
func WithAuthenticator(fn Authenticator) Option {
	return func(s *Server) error {
		if fn == nil {
			return errors.New("server: nil authenticator")
		}
		s.authenticate = fn
		return nil
	}
}

func WithDriver(d transport.Driver) Option {
	return func(s *Server) error { s.overrides = append(s.overrides, d); return nil }
}

func WithGracePeriod(d time.Duration) Option {
	return func(s *Server) error {
		if d < 0 || d > math.MaxUint32*time.Millisecond {
			return errors.New("server: invalid grace period in milliseconds")
		}
		s.grace = ((d + time.Millisecond - 1) / time.Millisecond) * time.Millisecond
		return nil
	}
}

// WithCompression enables LZ4 for clients that offer it. The default is false.
func WithCompression(enabled bool) Option {
	return func(s *Server) error {
		s.compression = enabled
		return nil
	}
}

func WithLimits(l Limits) Option {
	return func(s *Server) error {
		if err := l.Validate(); err != nil {
			return err
		}
		if l.GlobalSendBytes < 1 || l.GlobalReceiveBytes < int64(l.MaxPlain) || l.DetachedBytes < 0 || l.DetachedSessions < 0 {
			return errors.New("server: invalid buffer capacity")
		}
		if l.ConnectionsPerIP < 1 || l.HandshakesPerIP < 1 || l.Handshakes < 1 || l.HandshakeTimeout <= 0 || l.AuthTimeout <= 0 {
			return errors.New("server: invalid handshake limit")
		}
		if l.ControlRate < 1 || l.ControlBurst < 1 {
			return errors.New("server: invalid control frame limit")
		}
		s.limits = l
		return nil
	}
}

func WithLogger(l *slog.Logger) Option {
	return func(s *Server) error {
		if l == nil {
			return errors.New("server: nil logger")
		}
		s.logger = l
		return nil
	}
}
