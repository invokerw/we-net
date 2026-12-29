// Package server 接入有序链路，认证并管理跨连接保留的玩家会话。
package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
)

type Stats struct {
	Sessions, Connected, Disconnected int
	AuthSuccesses, ResumeSuccesses    uint64
	Sent, Received, Kicked, Destroyed uint64
}

type boundListener struct {
	transport.Listener
	scheme transport.Scheme
}

type Server struct {
	endpoints   []string
	overrides   []transport.Driver
	drivers     *transport.Registry
	auth        map[string]Authenticator
	limits      Limits
	compression bool
	keys        *secure.ServerKey

	mu        sync.Mutex
	listeners []boundListener
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	serveErr  error
	workers   sync.WaitGroup
	slots     chan struct{}
	manager   *intsession.Manager

	onGameData         func(session.Session, *pb.GameData)
	onSessionNew       func(session.Session)
	onSessionDestroyed func(session.Session)

	authOK, resumeOK  atomic.Uint64
	sent, received    atomic.Uint64
	kicked, destroyed atomic.Uint64
}

// New 创建会话管理器。回调应在启动监听前注册。
func New(listen []string, opts ...Option) (*Server, error) {
	if len(listen) == 0 {
		return nil, errors.New("server: listener required")
	}
	s := &Server{endpoints: slices.Clone(listen), limits: DefaultLimits(), auth: make(map[string]Authenticator),
		done: make(chan struct{})}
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
	if s.keys != nil && s.limits.MaxPlain > protocol.MaxEncrypted {
		return nil, errors.New("server: encrypted message limit exceeded")
	}
	s.slots = make(chan struct{}, s.limits.Handshakes)
	s.manager = intsession.NewManager(codec.NewMessageFactory(), &intsession.ManagerConfig{
		ReconnectTimeout:  s.limits.ReconnectTimeout,
		HeartbeatTimeout:  s.limits.HeartbeatTimeout,
		HeartbeatInterval: s.limits.HeartbeatInterval,
		MaxPlain:          s.limits.MaxPlain,
		PacketCodec:       codec.NewPacketCodec(codec.CompressionConfig{Enabled: s.compression}),
	})
	s.manager.OnSessionDestroyed(s.sessionDestroyed)
	return s, nil
}

func (s *Server) Manager() *intsession.Manager { return s.manager }

func (s *Server) OnGameData(handler func(session.Session, *pb.GameData)) { s.onGameData = handler }

func (s *Server) OnSessionNew(handler func(session.Session)) { s.onSessionNew = handler }

func (s *Server) OnSessionDestroyed(handler func(session.Session)) { s.onSessionDestroyed = handler }

func (s *Server) sessionDestroyed(sess *intsession.SessionImpl) {
	s.destroyed.Add(1)
	if s.onSessionDestroyed != nil {
		s.onSessionDestroyed(sess)
	}
}

func (s *Server) Stats() Stats {
	st := s.manager.SessionStats()
	return Stats{Sessions: st.Total, Connected: st.Connected, Disconnected: st.Disconnected,
		AuthSuccesses: s.authOK.Load(), ResumeSuccesses: s.resumeOK.Load(),
		Sent: s.sent.Load(), Received: s.received.Load(), Kicked: s.kicked.Load(), Destroyed: s.destroyed.Load()}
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
	var opened []boundListener
	rollback := func(err error) error {
		s.cancel()
		for _, l := range opened {
			l.Close()
		}
		s.manager.Close()
		close(s.done)
		return err
	}
	for _, ep := range s.endpoints {
		driver, _ := s.drivers.Lookup(ep)
		l, err := driver.Listen(s.ctx, ep)
		if err != nil {
			return rollback(fmt.Errorf("listen %s: %w", ep, err))
		}
		opened = append(opened, boundListener{Listener: l, scheme: driver.Scheme()})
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

func (s *Server) accept(l boundListener) {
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
			s.workers.Go(func() { s.handleConn(link, l.scheme) })
		default:
			link.Close()
		}
	}
}

// 链路握手和认证或恢复共用同一个并发名额和截止时间。
func (s *Server) handleConn(conn protocol.Link, scheme transport.Scheme) {
	defer conn.Close()
	ctx, cancel := context.WithTimeout(s.ctx, s.limits.HandshakeTimeout)
	sess, link, err := s.handshake(ctx, conn, scheme)
	cancel()
	<-s.slots
	if err != nil {
		return
	}
	s.readLoop(link, sess)
}

func (s *Server) readLoop(conn protocol.Link, sess *intsession.SessionImpl) {
	for s.ctx.Err() == nil && sess.State() == session.StateConnected {
		packet, err := protocol.Read(s.ctx, conn)
		if err != nil {
			if errors.Is(err, session.ProtocolError) || s.limits.ReconnectTimeout == 0 {
				sess.CloseConn(conn)
			} else {
				sess.Disconnect(conn)
			}
			return
		}
		if err := sess.HandlePacket(conn, packet); err != nil {
			sess.CloseConn(conn)
			return
		}
	}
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
