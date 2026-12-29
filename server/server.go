// Package server 接入有序链路，认证并管理跨连接保留的玩家会话。
package server

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type listenTarget struct {
	endpoint string
	driver   transport.Driver
}

type boundListener struct {
	transport.Listener
	scheme transport.Scheme
}

type Server struct {
	config  serverConfig
	targets []listenTarget
	manager *intsession.Manager

	mu        sync.Mutex
	listeners []boundListener
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	serveErr  error
	workers   sync.WaitGroup
	slots     chan struct{}

	onGameData         func(session.Session, *pb.GameData)
	onSessionNew       func(session.Session)
	onSessionDestroyed func(session.Session)

	stats serverStats
}

// New 创建会话管理器。回调应在启动监听前注册。
func New(listen []string, opts ...Option) (*Server, error) {
	if len(listen) == 0 {
		return nil, errors.New("server: listener required")
	}
	s := &Server{
		config: serverConfig{limits: DefaultLimits(), auth: make(map[string]Authenticator)},
		done:   make(chan struct{}),
	}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("server: nil option")
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	targets, err := resolveTargets(listen, s.config.overrides)
	if err != nil {
		return nil, err
	}
	s.config.overrides = nil
	s.targets = targets
	limits := s.config.limits
	if s.config.keys != nil && limits.MaxPlain > protocol.MaxEncrypted {
		return nil, errors.New("server: encrypted message limit exceeded")
	}
	s.slots = make(chan struct{}, limits.Handshakes)
	s.manager = intsession.NewManager(codec.NewMessageFactory(), &intsession.ManagerConfig{
		ReconnectTimeout:  limits.ReconnectTimeout,
		HeartbeatTimeout:  limits.HeartbeatTimeout,
		HeartbeatInterval: limits.HeartbeatInterval,
		MaxPlain:          limits.MaxPlain,
		PacketCodec:       codec.NewPacketCodec(codec.CompressionConfig{Enabled: s.config.compression}),
	})
	s.manager.OnSessionDestroyed(s.sessionDestroyed)
	return s, nil
}

func resolveTargets(listen []string, overrides []transport.Driver) ([]listenTarget, error) {
	registry, err := drivers.NewRegistry(overrides...)
	if err != nil {
		return nil, err
	}
	targets := make([]listenTarget, len(listen))
	for i, endpoint := range listen {
		driver, err := registry.Lookup(endpoint)
		if err != nil {
			return nil, err
		}
		targets[i] = listenTarget{endpoint: endpoint, driver: driver}
	}
	return targets, nil
}

func (s *Server) Manager() *intsession.Manager { return s.manager }

// Start 在所有监听器成功绑定后返回。使用端口 0 时通过 ListenAddrs 查询实际地址。
func (s *Server) Start() error { return s.start(context.Background()) }

func (s *Server) start(parent context.Context) error {
	s.mu.Lock()
	if s.ctx != nil {
		s.mu.Unlock()
		return errors.New("server: already started or stopped")
	}
	s.ctx, s.cancel = context.WithCancel(parent)
	s.mu.Unlock()

	opened := make([]boundListener, 0, len(s.targets))
	rollback := func(err error) error {
		s.cancel()
		for _, l := range opened {
			l.Close()
		}
		s.manager.Close()
		s.serveErr = err
		close(s.done)
		return err
	}
	for _, target := range s.targets {
		l, err := target.driver.Listen(s.ctx, target.endpoint)
		if err != nil {
			return rollback(fmt.Errorf("listen %s: %w", target.endpoint, err))
		}
		opened = append(opened, boundListener{Listener: l, scheme: target.driver.Scheme()})
	}
	s.mu.Lock()
	if err := s.ctx.Err(); err != nil {
		s.mu.Unlock()
		return rollback(err)
	}
	s.listeners = opened
	s.mu.Unlock()
	for _, l := range opened {
		s.workers.Go(func() { s.accept(l) })
	}
	go s.stopWhenCanceled()
	return nil
}

// Serve 启动并等待服务停止。启动成功后取消 ctx 等同于正常停机。
func (s *Server) Serve(ctx context.Context) error {
	if err := s.start(ctx); err != nil {
		return err
	}
	return s.Wait()
}

// Wait 等待服务停止并返回启动或接入错误，正常停机返回 nil。可在 Start 后并发调用。
func (s *Server) Wait() error {
	<-s.done
	return s.serveErr
}

func (s *Server) ListenAddrs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	addresses := make([]string, len(s.listeners))
	for i, l := range s.listeners {
		addresses[i] = l.Addr().String()
	}
	return addresses
}

// Shutdown 停止接入，取消握手，关闭所有会话并等待连接协程退出。
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.ctx == nil {
		s.ctx, s.cancel = context.WithCancel(context.Background())
		go s.stopWhenCanceled()
	}
	s.cancel()
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) stopWhenCanceled() {
	<-s.ctx.Done()
	for _, l := range s.listeners {
		l.Close()
	}
	s.manager.Close()
	s.workers.Wait()
	close(s.done)
}
