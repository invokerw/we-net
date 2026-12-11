package server

import (
	"crypto/ecdh"
	"errors"
	"log/slog"
	"math"
	"time"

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

// WithServerKey enables Noise using the server's static X25519 private key.
func WithServerKey(key *ecdh.PrivateKey) Option {
	return func(s *Server) error {
		if key == nil || key.Curve() != ecdh.X25519() {
			return errors.New("server: expected X25519 private key")
		}
		s.key = key
		return nil
	}
}

// WithPlaintext explicitly selects the default mode and conflicts with WithServerKey.
// WSS still uses TLS.
func WithPlaintext() Option {
	return func(s *Server) error {
		s.explicitPlaintext = true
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

func WithHandler(h Handler) Option {
	return func(s *Server) error {
		if h == nil {
			return errors.New("server: nil handler")
		}
		s.handler = h
		return nil
	}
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

// WithCompression enables DEFLATE for clients that offer it. The default is false.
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
