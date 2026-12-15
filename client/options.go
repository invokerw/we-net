package client

import (
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"

	"github.com/invokerw/we-net/transport"
)

// WithServerPublicKey enables strict mode. Every link must use encryption
// and prove possession of the pinned Ed25519 signing key, including over WSS.
func WithServerPublicKey(key ed25519.PublicKey) Option {
	return func(c *Client) error {
		if len(key) != ed25519.PublicKeySize {
			return errors.New("client: expected Ed25519 public key")
		}
		c.security.Pinned = slices.Clone(key)
		return nil
	}
}

// WithTrustedWSS requires the built-in WSS driver with TLS verification.
// It does not change how the client handles protocol encryption.
func WithTrustedWSS() Option {
	return func(c *Client) error {
		c.trustedWSS = true
		return nil
	}
}

// WithCredentials registers a [Credentials] provider for server requests.
// Without a provider the server receives an empty credential.
// The provider must not synchronously call Connect or Close on the same client.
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

// WithCompression allows LZ4 during session negotiation. The default is true.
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
