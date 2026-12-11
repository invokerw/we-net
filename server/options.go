package server

import (
	"crypto/ecdh"
	"errors"
	"log/slog"
	"math"
	"slices"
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

func WithListen(endpoints ...string) Option {
	return func(s *Server) error { s.endpoints = slices.Clone(endpoints); return nil }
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

// WithCallbacks creates the application callbacks once for each authenticated
// logical session, including sessions that later resume on a different link.
func WithCallbacks(factory func(Principal) session.Callbacks) Option {
	return func(s *Server) error {
		if factory == nil {
			return errors.New("server: nil callback factory")
		}
		s.newCallbacks = factory
		return nil
	}
}

func WithAuthenticator(a Authenticator) Option {
	return func(s *Server) error {
		if a == nil {
			return errors.New("server: nil authenticator")
		}
		s.authenticate = a
		return nil
	}
}

func WithServerKey(k *ecdh.PrivateKey) Option {
	return func(s *Server) error {
		if k == nil || k.Curve() != ecdh.X25519() {
			return errors.New("server: expected X25519 private key")
		}
		s.key = k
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

// WithCompression allows DEFLATE during session negotiation. The default is true.
// Disabling it at either endpoint selects uncompressed DATA in both directions.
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
