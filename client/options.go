package client

import (
	"crypto/ecdh"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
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
