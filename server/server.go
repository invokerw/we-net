// Package server 在多个传输端点接入游戏会话。
package server

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

// EventHandler 处理服务端生命周期事件，所有会话共用同一个处理器。
type EventHandler interface {
	session.EventHandler
	// OnBoot 在所有监听器绑定成功后、开始接收连接前调用一次。
	OnBoot(*Server)
	// OnShutdown 在已启动的服务完成链路清理和所有会话回调后调用一次。
	OnShutdown(*Server)
}

// BuiltinHandler 可嵌入业务类型，这样只需实现关心的事件处理方法。
type BuiltinHandler struct{ session.BuiltinHandler }

func (BuiltinHandler) OnBoot(*Server)     {}
func (BuiltinHandler) OnShutdown(*Server) {}

type serverConfig struct {
	compression bool
	endpoints   []string
	overrides   []transport.Driver
	handler     EventHandler

	encryption encryptionConfig // 仅在 New 中使用
	limits     Limits
	logger     *slog.Logger
}

// Server 在多个监听端点之间共享会话注册表、连接名额和握手密钥。
type Server struct {
	serverConfig

	// 运行时资源
	drivers *transport.Registry // 按端点协议选择监听驱动
	keys    *secure.KeyPool     // 所有端点共用，未启用协议加密时为 nil

	// 生命周期管理
	mu                sync.Mutex         // 保护服务的启动和关闭过程
	serving, stopping bool               // Serve 是否仍在运行、是否已开始停服
	acceptCtx         context.Context    // 控制连接接入、候选握手和离线会话回收
	stopAccept        context.CancelFunc // 停止接入，已绑定的链路仍可排空消息
	drainCtx          context.Context    // 控制停服时已有会话的消息排空过程
	done              chan struct{}      // 停服清理结束时关闭，唤醒所有 Shutdown 调用方
	workers           sync.WaitGroup     // 等待接入、握手和过期回收协程退出

	// 连接准入管理
	admission admission
	// 会话管理
	sessions sessionRegistry
}

// Option 在 New 创建服务端时应用，所有监听端点共享配置。
type Option func(*Server) error

// New 创建服务端，所有监听端点和会话共用同一个事件处理器。
// 应用登录在握手完成后进行。压缩和加密默认关闭。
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
	s.encryption = encryptionConfig{} // 密钥池已持有签名密钥的副本
	if err != nil {
		return nil, err
	}
	s.acceptCtx, s.stopAccept = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.sessions.init(s.limits, s.handler)
	s.sessions.logger = s.logger
	s.admission.ips = make(map[string]*ipUsage)
	s.overrides = nil
	return s, nil
}

// RotateRSAKeys 为后续握手生成新的 RSA 密钥池。
// 正在进行的握手和活动会话继续使用各自已选定的密钥。
func (s *Server) RotateRSAKeys() error {
	if s.keys == nil {
		return errors.New("server: encryption disabled")
	}
	return s.keys.Rotate()
}
