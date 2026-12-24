// Package server 接入有序链路，认证并管理跨连接保留的玩家会话。
package server

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Stats struct {
	Sessions                       int
	AuthSuccesses, ResumeSuccesses uint64
}

type Server struct {
	endpoints   []string
	overrides   []transport.Driver
	drivers     *transport.Registry
	handler     session.EventHandler
	auth        map[string]Authenticator
	limits      Limits
	compression bool
	key         ed25519.PrivateKey
	keys        *secure.ServerKey

	mu        sync.Mutex // 同时保护停机和双索引提交，不在锁内执行 I/O 或业务回调
	listeners []transport.Listener
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	serveErr  error
	workers   sync.WaitGroup
	slots     chan struct{}
	nextID    atomic.Uint64
	sessions  map[uint64]*entry
	users     map[string]*protocol.Session
	stats     Stats
}

// New 不启动后台协程。未配置认证器时只接受空方法的匿名连接。
func New(listen []string, h session.EventHandler, opts ...Option) (*Server, error) {
	if len(listen) == 0 || h == nil {
		return nil, errors.New("server: listener and handler required")
	}
	s := &Server{endpoints: slices.Clone(listen), handler: h, limits: DefaultLimits(), auth: make(map[string]Authenticator),
		sessions: make(map[uint64]*entry), users: make(map[string]*protocol.Session), done: make(chan struct{})}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("server: nil option")
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}
	r, err := drivers.NewRegistry(s.overrides...)
	if err != nil {
		return nil, err
	}
	s.drivers = r
	for _, ep := range listen {
		if _, err := r.Lookup(ep); err != nil {
			return nil, err
		}
	}
	if s.key != nil {
		if s.limits.MaxPlain > protocol.MaxEncrypted {
			return nil, errors.New("server: encrypted message limit exceeded")
		}
		s.keys, err = secure.NewServerKey(s.key)
		s.key = nil
		if err != nil {
			return nil, err
		}
	}
	s.slots = make(chan struct{}, s.limits.Handshakes)
	return s, nil
}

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
	var opened []transport.Listener
	for _, ep := range s.endpoints {
		driver, _ := s.drivers.Lookup(ep)
		l, err := driver.Listen(s.ctx, ep)
		if err != nil {
			s.cancel()
			for _, prev := range opened {
				prev.Close()
			}
			close(s.done)
			return fmt.Errorf("listen %s: %w", ep, err)
		}
		opened = append(opened, l)
	}
	s.mu.Lock()
	s.listeners = opened
	s.mu.Unlock()
	for _, l := range opened {
		s.workers.Go(func() { s.accept(l) })
	}
	go s.stopWhenCanceled()
	return nil
}

func (s *Server) Serve(ctx context.Context) error {
	if err := s.start(ctx); err != nil {
		return err
	}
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

func (s *Server) accept(l transport.Listener) {
	for s.ctx.Err() == nil {
		link, err := l.Accept(s.ctx)
		if err != nil {
			s.mu.Lock()
			if s.ctx.Err() == nil {
				s.serveErr = err
				s.cancel()
			}
			s.mu.Unlock()
			return
		}
		select {
		case s.slots <- struct{}{}:
			s.workers.Go(func() {
				defer func() { <-s.slots }()
				ctx, cancel := context.WithTimeout(s.ctx, s.limits.HandshakeTimeout)
				defer cancel()
				stop := context.AfterFunc(ctx, func() { link.Close() })
				defer stop()
				if err := s.handshake(ctx, link); err != nil {
					link.Close()
				}
			})
		default:
			link.Close()
		}
	}
}

// Shutdown 先阻止新登记，再取消握手并结束已发布会话。可重复调用。
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.ctx == nil {
		s.ctx, s.cancel = context.WithCancel(context.Background())
		close(s.done)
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
	s.mu.Lock()
	for _, e := range s.sessions {
		e.s.Terminate(session.Shutdown)
	}
	s.mu.Unlock()
	s.workers.Wait()
	close(s.done)
}

func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.stats
	st.Sessions = len(s.sessions)
	return st
}
