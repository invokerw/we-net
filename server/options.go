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

// Limits 配置单个会话的消息和恢复限制，以及所有监听端点共享的连接和握手限制。
type Limits struct {
	session.Limits // 每个会话独立生效的收发和重放限制

	MaxPlain    int           // 双向单条消息原始载荷上限（字节），按压缩前的大小计算
	GracePeriod time.Duration // 断线重连宽限期，0 表示关闭恢复

	ConnectionsPerIP int           // 单个 IP 的并发连接数上限，含握手中的连接
	HandshakesPerIP  int           // 单个 IP 的并发握手数上限
	Handshakes       int           // 所有监听地址共享的并发握手数上限
	HandshakeTimeout time.Duration // 新建或恢复会话时单次握手的超时时间
}

// DefaultLimits 返回完整的默认配置，调用方可按需修改后传给 WithLimits。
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
	enabled  *bool // 为 nil 时，单独设置 WithServerKey 即可启用加密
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

// WithEncryption 控制是否启用 RSA 换钥和 AES-GCM 记录加密，默认关闭。
// 启用后，若未通过 WithServerKey 指定身份，New 会为每个 Server
// 生成一对仅存于内存的 Ed25519 身份密钥。
func WithEncryption(enabled bool) Option {
	return func(s *Server) error {
		s.encryption.enabled = &enabled
		return nil
	}
}

// WithServerKey 启用加密，并指定每次握手签名使用的 Ed25519 身份密钥，
// 断线恢复时也使用该密钥。此选项与 WithEncryption(false) 冲突。
func WithServerKey(key ed25519.PrivateKey) Option {
	return func(s *Server) error {
		if len(key) != ed25519.PrivateKeySize {
			return errors.New("server: expected Ed25519 private key")
		}
		s.encryption.signer = key
		return nil
	}
}

// WithRSAKeyPoolSize 设置服务启动前在内存中生成的 RSA-3072 密钥对数量。
// 这些密钥用于握手换钥，默认生成一对。使用此选项需要开启加密。
func WithRSAKeyPoolSize(n int) Option {
	return func(s *Server) error {
		if n < 1 {
			return errors.New("server: expected a positive RSA key pool size")
		}
		s.encryption.poolSize = n
		return nil
	}
}

// WithDriver 注册有序传输驱动，覆盖同一协议的内置驱动。
func WithDriver(d transport.Driver) Option {
	return func(s *Server) error { s.overrides = append(s.overrides, d); return nil }
}

// WithCompression 控制是否启用双向 LZ4 压缩，默认关闭。
func WithCompression(enabled bool) Option {
	return func(s *Server) error {
		s.compression = enabled
		return nil
	}
}

// Validate 检查队列容量、协议字段的取值范围和连接准入参数。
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

// WithLimits 校验并替换整套限制。恢复宽限期向上取整到毫秒。
func WithLimits(l Limits) Option {
	return func(s *Server) error {
		if err := l.Validate(); err != nil {
			return err
		}
		s.limits = l
		// 本地截止时间和 HELLO 中的宽限期使用相同的整数毫秒值。
		s.limits.GracePeriod = ((l.GracePeriod + time.Millisecond - 1) / time.Millisecond) * time.Millisecond
		return nil
	}
}

// WithLogger 设置服务端及其会话引擎共用的日志记录器，默认使用 slog.Default()。
func WithLogger(l *slog.Logger) Option {
	return func(s *Server) error {
		if l == nil {
			return errors.New("server: nil logger")
		}
		s.logger = l
		return nil
	}
}
