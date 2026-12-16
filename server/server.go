// Package server accepts game sessions across transport endpoints.
package server

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

// EventHandler handles server lifecycle events and is shared by all sessions.
type EventHandler interface {
	session.EventHandler
	OnBoot(*Server)
	OnShutdown(*Server)
}

// BuiltinHandler can be embedded to implement only the events of interest.
type BuiltinHandler struct{ session.BuiltinHandler }

func (BuiltinHandler) OnBoot(*Server)     {}
func (BuiltinHandler) OnShutdown(*Server) {}

type serverConfig struct {
	compression bool
	endpoints   []string
	overrides   []transport.Driver
	handler     EventHandler

	encryption encryptionConfig // used only during New
	limits     Limits
	grace      time.Duration // 断线重连宽限期
	logger     *slog.Logger
}

type Server struct {
	serverConfig

	// 运行时资源
	drivers *transport.Registry
	keys    *secure.KeyPool

	// 生命周期管理
	mu                sync.Mutex // service startup and shutdown
	serving, stopping bool
	acceptCtx         context.Context
	stopAccept        context.CancelFunc
	drainCtx          context.Context // 控制停服时已有会话的消息排空过程
	done              chan struct{}
	workers           sync.WaitGroup

	// 连接准入管理
	admission admission
	// 会话管理
	sessions sessionRegistry
}

type Option func(*Server) error

// New creates a server with one handler for all listen endpoints and sessions.
// Application login runs after the handshake. Compression and encryption are off by default.
func New(listen []string, handler EventHandler, opts ...Option) (*Server, error) {
	if len(listen) == 0 {
		return nil, errors.New("server: at least one listen endpoint required")
	}
	if protocol.IsNilHandler(handler) {
		return nil, errors.New("server: nil event handler")
	}
	s := &Server{serverConfig: serverConfig{
		endpoints: slices.Clone(listen),
		handler:   handler,
		limits:    DefaultLimits(),
		grace:     120 * time.Second,
		logger:    slog.Default(),
	}}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("server: nil option")
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	registry, err := drivers.NewRegistry(s.overrides...)
	if err != nil {
		return nil, err
	}
	s.drivers = registry
	for _, ep := range s.endpoints {
		if _, err := registry.Lookup(ep); err != nil {
			return nil, err
		}
	}
	s.keys, err = s.encryption.newKeyPool()
	s.encryption = encryptionConfig{} // the pool owns its copy of the signing key
	if err != nil {
		return nil, err
	}
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.limits, s.grace, s.handler)
	s.admission.ips = make(map[string]*ipUsage)
	s.overrides = nil
	return s, nil
}

// RotateRSAKeys generates a new exchange pool for subsequent handshakes.
// In-flight handshakes and active sessions keep their selected keys.
func (s *Server) RotateRSAKeys() error {
	if s.keys == nil {
		return errors.New("server: encryption disabled")
	}
	return s.keys.Rotate()
}
