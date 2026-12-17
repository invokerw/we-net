package server

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

type Limits struct {
	session.Limits // 每个会话独立生效的收发和重放限制

	MaxPlain    int           // 双向单条消息原始载荷上限（字节），按压缩前的大小计算
	GracePeriod time.Duration // 断线重连宽限期，0 表示关闭恢复

	ConnectionsPerIP int           // 单个 IP 的并发连接数上限，含握手中的连接
	HandshakesPerIP  int           // 单个 IP 的并发握手数上限
	Handshakes       int           // 所有监听地址共享的并发握手数上限
	HandshakeTimeout time.Duration // 新建或恢复会话时单次握手的超时时间
}

func DefaultLimits() Limits {
	return Limits{
		Limits:           session.DefaultLimits(),
		MaxPlain:         wire.DefaultMaxPlain,
		GracePeriod:      120 * time.Second,
		ConnectionsPerIP: 128,
		HandshakesPerIP:  8,
		Handshakes:       256,
		HandshakeTimeout: 5 * time.Second,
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

func WithDriver(d transport.Driver) Option {
	return func(s *Server) error { s.overrides = append(s.overrides, d); return nil }
}

// WithCompression enables LZ4 for both directions. The default is false.
func WithCompression(enabled bool) Option {
	return func(s *Server) error {
		s.compression = enabled
		return nil
	}
}

func (l Limits) Validate() error {
	if err := l.Limits.Validate(); err != nil {
		return err
	}
	if l.MaxPlain < 1 || l.MaxPlain > wire.MaxPlain {
		return errors.New("server: invalid maximum message size")
	}
	if l.GracePeriod < 0 || l.GracePeriod > math.MaxUint32*time.Millisecond {
		return errors.New("server: invalid grace period in milliseconds")
	}
	if l.ConnectionsPerIP < 1 || l.HandshakesPerIP < 1 || l.Handshakes < 1 || l.HandshakeTimeout <= 0 {
		return errors.New("server: invalid handshake limit")
	}
	return nil
}

func WithLimits(l Limits) Option {
	return func(s *Server) error {
		if err := l.Validate(); err != nil {
			return err
		}
		s.limits = l
		// The local deadline and HELLO share the same whole milliseconds.
		s.limits.GracePeriod = ((l.GracePeriod + time.Millisecond - 1) / time.Millisecond) * time.Millisecond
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
