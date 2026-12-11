package client

import (
	"crypto/ecdh"
	"crypto/tls"
	"errors"
	"log/slog"

	"github.com/invokerw/we-net/transport"
)

// WithServerPublicKey enables Noise and pins the server's X25519 public key.
func WithServerPublicKey(key *ecdh.PublicKey) Option {
	return func(c *Client) error {
		if key == nil || key.Curve() != ecdh.X25519() {
			return errors.New("client: expected X25519 public key")
		}
		c.key = key
		return nil
	}
}

// WithPlaintext explicitly selects the default mode and conflicts with WithServerPublicKey.
// WSS still uses TLS.
func WithPlaintext() Option {
	return func(c *Client) error {
		c.explicitPlaintext = true
		return nil
	}
}

// WithCredentials supplies player credentials when the server requests them
// during login or recovery. Without a provider the server receives an empty credential.
func WithCredentials(fn Credentials) Option {
	return func(c *Client) error {
		if fn == nil {
			return errors.New("client: nil credential provider")
		}
		c.credentials = fn
		return nil
	}
}

func WithReconnect(p ReconnectPolicy) Option {
	return func(c *Client) error {
		if p.Initial <= 0 || p.Maximum < p.Initial || p.StableAfter <= 0 {
			return errors.New("client: invalid reconnect policy")
		}
		c.policy = p
		return nil
	}
}

// WithCompression allows DEFLATE during session negotiation. The default is true.
// Disabling it at either endpoint selects uncompressed DATA in both directions.
func WithCompression(enabled bool) Option {
	return func(c *Client) error {
		c.compression = enabled
		return nil
	}
}

func WithLimits(l Limits) Option {
	return func(c *Client) error {
		if err := l.Validate(); err != nil {
			return err
		}
		c.limits = l
		return nil
	}
}

func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *Client) error {
		if cfg == nil {
			return errors.New("client: nil TLS config")
		}
		c.tls = cfg.Clone()
		return nil
	}
}

func WithStateHandler(fn StateHandler) Option {
	return func(c *Client) error {
		if fn == nil {
			return errors.New("client: nil state handler")
		}
		c.state = fn
		return nil
	}
}

func WithLogger(l *slog.Logger) Option {
	return func(c *Client) error {
		if l == nil {
			return errors.New("client: nil logger")
		}
		c.logger = l
		return nil
	}
}

// WithDriver installs an ordered transport driver, overriding the built-in for
// its scheme. A custom WSS driver is responsible for its own TLS configuration.
func WithDriver(d transport.Driver) Option {
	return func(c *Client) error {
		if d == nil {
			return errors.New("client: nil driver")
		}
		c.overrides = append(c.overrides, d)
		return nil
	}
}
