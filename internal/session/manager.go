// Package session 实现跨连接保留的会话和服务端会话管理器。
package session

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/session"
)

// 令牌格式仅由服务端管理。前 8 字节用于查找会话，后 32 字节是随机凭据。
const tokenSize = 8 + 32

// Manager 按会话 ID 和非空用户 ID 索引已完成认证的会话。
type Manager struct {
	mu                 sync.RWMutex
	sessions           map[uint64]*SessionImpl
	userSessions       map[string]*SessionImpl
	nextID             atomic.Uint64
	messageFactory     *codec.MessageFactory
	config             ManagerConfig
	onSessionDestroyed func(*SessionImpl)

	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

type ManagerConfig struct {
	ReconnectTimeout  time.Duration
	HeartbeatTimeout  time.Duration
	HeartbeatInterval time.Duration
	Logger            *slog.Logger
	PacketCodec       *codec.PacketCodec
	MaxPlain          int
}

// DefaultManagerConfig 的 PacketCodec 由服务端按压缩配置注入。
func DefaultManagerConfig() *ManagerConfig {
	return &ManagerConfig{
		ReconnectTimeout:  300 * time.Second,
		HeartbeatTimeout:  5 * time.Second,
		HeartbeatInterval: time.Second,
		MaxPlain:          protocol.MaxPlain,
	}
}

func NewManager(messageFactory *codec.MessageFactory, config *ManagerConfig) *Manager {
	if config == nil || config.PacketCodec == nil {
		panic("session manager config and packet codec are required")
	}
	m := &Manager{
		sessions:       make(map[uint64]*SessionImpl),
		userSessions:   make(map[string]*SessionImpl),
		messageFactory: messageFactory,
		config:         *config,
		closeCh:        make(chan struct{}),
	}
	if m.config.Logger == nil {
		m.config.Logger = slog.Default()
	}
	m.wg.Go(m.cleanupLoop)
	return m
}

func (m *Manager) HeartbeatInterval() time.Duration { return m.config.HeartbeatInterval }

func (m *Manager) OnSessionDestroyed(handler func(*SessionImpl)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSessionDestroyed = handler
}

// NewSession 分配 ID 并保存服务端认证结果，认证应答写成功前由调用方负责回收。
func (m *Manager) NewSession(conn protocol.Link, userID string, authData any) *SessionImpl {
	id := m.nextID.Add(1)
	sess := NewSession(id, conn, m.messageFactory, m.config.PacketCodec, m.config.Logger.With("session_id", id))
	sess.userID, sess.authData = userID, authData
	if m.config.ReconnectTimeout > 0 {
		sess.token = make([]byte, tokenSize)
		binary.BigEndian.PutUint64(sess.token, id)
		rand.Read(sess.token[8:])
	}
	if m.config.MaxPlain > 0 {
		sess.maxPlain = m.config.MaxPlain
	}
	return sess
}

// AddSession 同时替换两张索引，调用方在锁外踢出并通知销毁旧会话。
func (m *Manager) AddSession(sess *SessionImpl) (kicked *SessionImpl) {
	userID := sess.userID
	m.mu.Lock()
	if m.sessions == nil {
		m.mu.Unlock()
		sess.Close()
		return nil
	}
	m.sessions[sess.ID()] = sess
	if userID != "" {
		if old := m.userSessions[userID]; old != nil && old != sess {
			delete(m.sessions, old.ID())
			kicked = old
		}
		m.userSessions[userID] = sess
	}
	m.mu.Unlock()
	return kicked
}

func (m *Manager) GetSession(id uint64) session.Session {
	if sess := m.GetSessionImpl(id); sess != nil {
		return sess
	}
	return nil
}

func (m *Manager) GetSessionImpl(id uint64) *SessionImpl {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[id]
}

// SessionForResume 校验完整令牌和恢复期限。会话状态与补发窗口由 ResumeWithHandshake 在锁内检查。
func (m *Manager) SessionForResume(token []byte) *SessionImpl {
	if m.config.ReconnectTimeout <= 0 || len(token) != tokenSize {
		return nil
	}
	sess := m.GetSessionImpl(binary.BigEndian.Uint64(token))
	if sess == nil || subtle.ConstantTimeCompare(sess.token, token) != 1 || sess.IsReconnectTimeout(m.config.ReconnectTimeout) {
		return nil
	}
	return sess
}

func (m *Manager) GetSessionByUserID(userID string) session.Session {
	if sess := m.GetSessionImplByUserID(userID); sess != nil {
		return sess
	}
	return nil
}

func (m *Manager) GetSessionImplByUserID(userID string) *SessionImpl {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.userSessions[userID]
}

func (m *Manager) cleanupLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.cleanup()
		case <-m.closeCh:
			return
		}
	}
}

// cleanup 在索引锁外断开、关闭和回调。恢复期间的握手由连接的截止时间约束。
func (m *Manager) cleanup() {
	var toClose, toDisconnect, toRemove []*SessionImpl
	m.mu.Lock()
	for id, sess := range m.sessions {
		switch sess.State() {
		case session.StateDisconnected:
			if sess.IsReconnectTimeout(m.config.ReconnectTimeout) {
				toClose = append(toClose, sess)
			}
		case session.StateConnected:
			if sess.IsTimeout(m.config.HeartbeatTimeout) {
				toDisconnect = append(toDisconnect, sess)
			}
		case session.StateClosed:
			delete(m.sessions, id)
			if user := sess.userID; m.userSessions[user] == sess {
				delete(m.userSessions, user)
			}
			toRemove = append(toRemove, sess)
		}
	}
	destroyed := m.onSessionDestroyed
	m.mu.Unlock()

	if destroyed != nil {
		for _, sess := range toRemove {
			destroyed(sess)
		}
	}
	for _, sess := range toClose {
		sess.expire(session.StateDisconnected, m.config.ReconnectTimeout)
	}
	for _, sess := range toDisconnect {
		sess.expire(session.StateConnected, m.config.HeartbeatTimeout)
	}
}

type SessionStats struct {
	Total, Connected, Disconnected int
}

func (m *Manager) SessionStats() SessionStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	stats := SessionStats{Total: len(m.sessions)}
	for _, sess := range m.sessions {
		switch sess.State() {
		case session.StateConnected:
			stats.Connected++
		case session.StateDisconnected:
			stats.Disconnected++
		}
	}
	return stats
}

func (m *Manager) Close() {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		close(m.closeCh)
		sessions, destroyed := m.sessions, m.onSessionDestroyed
		m.sessions, m.userSessions = nil, nil
		m.mu.Unlock()
		m.wg.Wait()

		for _, sess := range sessions {
			sess.Close()
		}
		if destroyed != nil {
			for _, sess := range sessions {
				destroyed(sess)
			}
		}
	})
}
