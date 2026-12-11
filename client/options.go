package client

import (
	"crypto/ecdh"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"

	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

func WithEndpoints(endpoints ...string) Option {
	return func(c *Client) error { c.endpoints = slices.Clone(endpoints); return nil }
}

func WithServerPublicKey(k *ecdh.PublicKey) Option {
	return func(c *Client) error {
		if k == nil || k.Curve() != ecdh.X25519() {
			return errors.New("client: expected X25519 public key")
		}
		c.key = k
		return nil
	}
}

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

// WithCallbacks sets the application callbacks for each logical session.
func WithCallbacks(cb session.Callbacks) Option {
	return func(c *Client) error {
		c.callbacks = cb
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
