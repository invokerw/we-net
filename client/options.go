package client

import (
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"

	"github.com/invokerw/we-net/transport"
)

// WithServerPublicKey 启用严格模式。每条链路都必须加密，服务端须通过签名证明
// 其持有指定 Ed25519 公钥对应的私钥。WSS 连接也须满足这些要求。
func WithServerPublicKey(key ed25519.PublicKey) Option {
	return func(c *Client) error {
		if len(key) != ed25519.PublicKeySize {
			return errors.New("client: expected Ed25519 public key")
		}
		c.security.Pinned = slices.Clone(key)
		return nil
	}
}

// WithTrustedWSS 要求使用内置 WSS 驱动并开启 TLS 证书验证。
// 此选项不改变客户端对协议层加密的处理方式。
func WithTrustedWSS() Option {
	return func(c *Client) error {
		c.trustedWSS = true
		return nil
	}
}

// WithReconnect 设置拨号退避策略。Initial 必须为正，Maximum 不得小于 Initial。
// 将 StableAfter 设为 0 可在每次断线时重置退避。
func WithReconnect(p ReconnectPolicy) Option {
	return func(c *Client) error {
		if p.Initial <= 0 || p.Maximum < p.Initial || p.StableAfter <= 0 {
			return errors.New("client: invalid reconnect policy")
		}
		c.policy = p
		return nil
	}
}

// WithLimits 设置客户端每个会话的本地队列容量，不改变服务端的配置。
func WithLimits(l Limits) Option {
	return func(c *Client) error {
		if err := l.Validate(); err != nil {
			return err
		}
		c.limits = l
		return nil
	}
}

// WithTLSConfig 为内置 WSS 驱动复制一份 TLS 配置。自定义驱动仍使用自己的配置。
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *Client) error {
		if cfg == nil {
			return errors.New("client: nil TLS config")
		}
		c.tls = cfg.Clone()
		return nil
	}
}

// WithLogger 设置客户端及其会话引擎共用的日志记录器，默认使用 slog.Default()。
func WithLogger(l *slog.Logger) Option {
	return func(c *Client) error {
		if l == nil {
			return errors.New("client: nil logger")
		}
		c.logger = l
		return nil
	}
}

// WithDriver 注册有序传输驱动，覆盖同一协议的内置驱动。
// 自定义 WSS 驱动需自行配置 TLS。
func WithDriver(d transport.Driver) Option {
	return func(c *Client) error {
		if d == nil {
			return errors.New("client: nil driver")
		}
		c.overrides = append(c.overrides, d)
		return nil
	}
}
