package protocol

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/session"
)

const sessionTokenSize = 8 + 32

// ManagerConfig 对应认证响应中的服务端配置，所有会话共享只读编解码器。
type ManagerConfig struct {
	ReconnectTimeout  time.Duration
	HeartbeatTimeout  time.Duration
	HeartbeatInterval time.Duration
	Limits            session.Limits
	MaxPlain          int
	Compression       bool
	Handler           session.EventHandler
}

type Manager struct {
	mu           sync.RWMutex
	sessions     map[uint64]*Session
	userSessions map[string]*Session
	nextID       atomic.Uint64
	config       ManagerConfig
	packetCodec  *codec.PacketCodec
	stopped      bool
	started      bool
	logins       uint64
	resumes      atomic.Uint64

	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	live      sync.WaitGroup // 包含已被替换、尚未结束回调的会话
}

func NewManager(cfg ManagerConfig) *Manager {
	return &Manager{
		config:       cfg,
		packetCodec:  codec.NewPacketCodec(codec.CompressionConfig{Enabled: cfg.Compression}),
		sessions:     make(map[uint64]*Session),
		userSessions: make(map[string]*Session),
		closeCh:      make(chan struct{}),
	}
}

// Start 在监听器全部打开后启动，构造和启动失败都不留下清理协程。
func (m *Manager) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started || m.stopped {
		return
	}
	m.started = true
	m.wg.Go(m.cleanupLoop)
}

// NewSession 分配身份，但在认证应答写成功前不登记、不启动收发。
func (m *Manager) NewSession(userID string, userData any) (*Session, []byte) {
	cfg := m.config
	s := newSession(Config{
		ID: m.nextID.Add(1), UserID: userID, UserData: userData, Handler: cfg.Handler,
		Limits: cfg.Limits, MaxPlain: cfg.MaxPlain, Compression: cfg.Compression,
		Heartbeat: cfg.HeartbeatInterval, Timeout: cfg.HeartbeatTimeout,
		Grace: cfg.ReconnectTimeout, ManagedTimeouts: true,
	}, m.packetCodec)
	binary.BigEndian.PutUint64(s.token[:8], s.ID())
	rand.Read(s.token[8:])
	token := s.token
	return s, token[:]
}

// AddSession 原子替换双索引。调用方在锁外通知旧会话下线。
func (m *Manager) AddSession(ctx context.Context, s *Session, conn Link) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped || ctx.Err() != nil {
		return nil, session.Shutdown
	}
	if s.State() != 0 || m.sessions[s.ID()] != nil {
		return nil, session.Busy
	}
	var old *Session
	var previous <-chan struct{}
	if userID := s.UserID(); userID != "" {
		old = m.userSessions[userID]
		if old != nil {
			delete(m.sessions, old.ID())
			previous = old.Done()
		}
		m.userSessions[userID] = s
	}
	m.sessions[s.ID()] = s
	m.logins++
	m.live.Add(1)
	s.Start(conn, previous, func() { m.remove(s) })
	return old, nil
}

// 在读协程完成 OnClose 后移除，旧会话退出不能误删同账号的新会话。
func (m *Manager) remove(s *Session) {
	m.mu.Lock()
	if m.sessions[s.ID()] == s {
		delete(m.sessions, s.ID())
	}
	if m.userSessions[s.UserID()] == s {
		delete(m.userSessions, s.UserID())
	}
	m.mu.Unlock()
	m.live.Done()
}

func (m *Manager) GetSession(id uint64) session.Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if s := m.sessions[id]; s != nil {
		return s
	}
	return nil
}

func (m *Manager) GetSessionByUserID(userID string) session.Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if s := m.userSessions[userID]; s != nil {
		return s
	}
	return nil
}

// ResumeWithHandshake 校验本实例的恢复凭据。网络操作期间不持索引锁。
func (m *Manager) ResumeWithHandshake(ctx context.Context, link Link, token []byte, ack uint32, reply func(uint32) error) (bool, error) {
	if len(token) != sessionTokenSize {
		return false, session.SessionGone
	}
	m.mu.RLock()
	s := m.sessions[binary.BigEndian.Uint64(token)]
	m.mu.RUnlock()
	if s == nil || subtle.ConstantTimeCompare(s.token[:], token) != 1 {
		return false, session.SessionGone
	}
	replied := false
	var respond func(uint32) error
	if reply != nil {
		respond = func(received uint32) error {
			replied = true // 即使只写出部分响应，也不能向同一条流写第二个结果。
			return reply(received)
		}
	}
	err := s.Resume(ctx, link, ack, respond)
	if err == nil {
		m.resumes.Add(1)
	}
	return replied, err
}

func (m *Manager) cleanupLoop() {
	interval := min(time.Second, m.config.HeartbeatTimeout)
	if m.config.ReconnectTimeout > 0 {
		interval = min(interval, m.config.ReconnectTimeout)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var sessions []*Session
	for {
		select {
		case <-m.closeCh:
			return
		case now := <-ticker.C:
			sessions = m.cleanup(now, sessions)
		}
	}
}

// 锁内取得快照，锁外逐个复核时间和状态，避免阻塞登录和查表。
func (m *Manager) cleanup(now time.Time, sessions []*Session) []*Session {
	m.mu.RLock()
	for _, s := range m.sessions {
		sessions = append(sessions, s)
	}
	m.mu.RUnlock()
	for _, s := range sessions {
		s.CheckTimeout(now)
	}
	clear(sessions)
	return sessions[:0]
}

type SessionStats struct {
	Total, Connected, Disconnected int
	AuthSuccesses, ResumeSuccesses uint64
}

func (m *Manager) SessionStats() SessionStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	stats := SessionStats{Total: len(m.sessions), AuthSuccesses: m.logins, ResumeSuccesses: m.resumes.Load()}
	for _, s := range m.sessions {
		switch s.State() {
		case session.StateActive:
			stats.Connected++
		case session.StateDetached:
			stats.Disconnected++
		}
	}
	return stats
}

// Close 先关闭登记入口并摘除索引，随后等待清理循环和所有会话退出。
func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.stopped = true
		close(m.closeCh)
		sessions := m.sessions
		m.sessions, m.userSessions = nil, nil
		m.mu.Unlock()
		m.wg.Wait()
		for _, s := range sessions {
			s.Terminate(session.Shutdown)
		}
		m.live.Wait()
	})
}
