package server

import (
	"context"
	"crypto/ed25519"
	"errors"
	"math"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

type Limits struct {
	MaxPlain                            int           // 压缩前的单条 APP 载荷字节数上限，不含帧头
	ReconnectTimeout                    time.Duration // 0 禁用恢复
	HeartbeatInterval, HeartbeatTimeout time.Duration
	Handshakes                          int
	HandshakeTimeout                    time.Duration
}

func DefaultLimits() Limits {
	defaults := intsession.DefaultManagerConfig()
	return Limits{
		MaxPlain:          8 << 10,
		ReconnectTimeout:  defaults.ReconnectTimeout,
		HeartbeatInterval: defaults.HeartbeatInterval,
		HeartbeatTimeout:  defaults.HeartbeatTimeout,
		Handshakes:        256,
		HandshakeTimeout:  10 * time.Second,
	}
}

func (l Limits) Validate() error {
	if l.MaxPlain < 1 || l.MaxPlain > protocol.MaxPlain || l.Handshakes < 1 || l.HandshakeTimeout <= 0 {
		return errors.New("server: invalid size or handshake limit")
	}
	for _, d := range []time.Duration{l.ReconnectTimeout, l.HeartbeatInterval, l.HeartbeatTimeout} {
		if d < 0 || d > math.MaxUint32*time.Millisecond || d%time.Millisecond != 0 {
			return errors.New("server: interval must fit in uint32 milliseconds")
		}
	}
	if l.HeartbeatInterval == 0 || l.HeartbeatTimeout <= l.HeartbeatInterval {
		return errors.New("server: heartbeat timeout must exceed positive interval")
	}
	return nil
}

type serverConfig struct {
	limits      Limits
	compression bool
	keys        *secure.ServerKey
	auth        map[string]Authenticator
	overrides   []transport.Driver // 仅在 New 解析监听端点时使用
}

type Option func(*Server) error

// ServerCallbacks contains optional callbacks for the server lifecycle.
// Configure callbacks with WithCallbacks before the server starts.
type ServerCallbacks struct {
	OnMessage          func(session.Session, uint16, []byte)
	OnSessionNew       func(session.Session)
	OnSessionDestroyed func(session.Session)
}

// WithCallbacks configures all server lifecycle callbacks.
func WithCallbacks(callbacks ServerCallbacks) Option {
	return func(s *Server) error {
		s.callbacks = callbacks
		return nil
	}
}

func WithDriver(d transport.Driver) Option {
	return func(s *Server) error {
		s.config.overrides = append(s.config.overrides, d)
		return nil
	}
}

func WithLimits(l Limits) Option {
	return func(s *Server) error {
		s.config.limits = l
		return l.Validate()
	}
}

func WithCompression(enabled bool) Option {
	return func(s *Server) error {
		s.config.compression = enabled
		return nil
	}
}

// WithServerKey 要求在 AUTH 或 RESUME 前完成加密换钥。客户端需配置对应公钥。
func WithServerKey(key ed25519.PrivateKey) Option {
	return func(s *Server) error {
		var err error
		s.config.keys, err = secure.NewServerKey(key)
		return err
	}
}

// Authenticator 应响应 ctx 取消。
type Authenticator func(ctx context.Context, request *pb.SessionAuth) (*AuthResult, error)

type AuthResult struct {
	UserID   string // 可信的非空账号标识，仅用于服务端索引和重复登录处理
	UserData any    // 仅供服务端 Session.AuthData() 读取
	Response []byte // 通过 SessionAuthAck.user_data 发给客户端
}

// WithAuthenticator 注册一种认证方法。注册后仅接受显式配置的方法。
func WithAuthenticator(method string, auth Authenticator) Option {
	return func(s *Server) error {
		if method == "" || auth == nil || s.config.auth[method] != nil {
			return errors.New("server: invalid or duplicate authentication method")
		}
		s.config.auth[method] = auth
		return nil
	}
}
