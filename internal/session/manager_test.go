package session

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/session"
)

func newManager(t *testing.T) *Manager {
	t.Helper()
	cfg := DefaultManagerConfig()
	if cfg.ReconnectTimeout != 300*time.Second || cfg.HeartbeatTimeout != 5*time.Second || cfg.HeartbeatInterval != time.Second {
		t.Fatal("unexpected manager defaults", cfg)
	}
	cfg.HeartbeatTimeout, cfg.ReconnectTimeout = 2*time.Second, 3*time.Second
	cfg.PacketCodec = codec.NewPacketCodec(codec.CompressionConfig{})
	m := NewManager(codec.NewMessageFactory(), cfg)
	t.Cleanup(m.Close)
	return m
}

func TestManagerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(t)
		defer m.Close()
		var destroyed []*SessionImpl
		m.OnSessionDestroyed(func(s *SessionImpl) {
			if m.GetSession(s.ID()) != nil || m.GetSessionByUserID(s.UserID()) != nil || s.State() != session.StateClosed {
				t.Error("destruction must follow removal")
			}
			destroyed = append(destroyed, s)
		})
		s := m.NewSession(newPipe(1))
		s.SetAuth("player", "data")
		if s.ID() != 1 || m.HeartbeatInterval() != time.Second || m.GetSession(s.ID()) != nil || m.GetSessionByUserID("player") != nil {
			t.Fatal("published before registration")
		}
		if m.AddSession(s) != nil || m.GetSessionImplByUserID("player") != s || m.GetSession(s.ID()) != s || s.AuthData() != "data" {
			t.Fatal("failed to publish")
		}
		synctest.Wait()
		if st := m.SessionStats(); st != (SessionStats{Total: 1, Connected: 1}) {
			t.Fatal(st)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if st := m.SessionStats(); st.Disconnected != 1 || st.Connected != 0 || m.GetSessionByUserID("player") != s {
			t.Fatal(st)
		}
		if _, err := s.ResumeWithHandshake(t.Context(), newPipe(1), 0, nil); err != nil {
			t.Fatal(err)
		}
		s.expire(session.StateDisconnected, 0)
		if s.State() != session.StateConnected || s.IsReconnectTimeout(0) {
			t.Fatal("stale timeout closed a resumed session")
		}
		time.Sleep(8 * time.Second)
		synctest.Wait()
		if m.SessionStats().Total != 0 || len(destroyed) != 1 || destroyed[0] != s {
			t.Fatal("expired session not removed exactly once", m.SessionStats(), destroyed)
		}
	})
}

func TestManagerReplacementAndShutdown(t *testing.T) {
	m := newManager(t)
	var destroyed int
	m.OnSessionDestroyed(func(s *SessionImpl) {
		if s.State() != session.StateClosed || m.SessionStats().Total != 0 {
			t.Error("unfinished shutdown")
		}
		destroyed++
	})
	old := m.NewSession(newPipe(1))
	old.SetAuth("player", nil)
	m.AddSession(old)
	old.Disconnect(old.Conn())
	next := m.NewSession(newPipe(1))
	next.SetAuth("player", nil)
	if m.AddSession(next) != old || m.GetSession(old.ID()) != nil || m.GetSessionByUserID("player") != next {
		t.Fatal("non-atomic replacement")
	}
	if old.State() != session.StateDisconnected || m.AddSession(next) != nil {
		t.Fatal("manager kicked a session or replaced itself")
	}
	old.Close()
	for range 2 {
		if m.AddSession(m.NewSession(newPipe(1))) != nil {
			t.Fatal("anonymous sessions collided")
		}
	}
	if m.SessionStats().Total != 3 || m.GetSessionByUserID("") != nil {
		t.Fatal(m.SessionStats())
	}
	m.Close()
	m.Close()
	late := m.NewSession(newPipe(1))
	m.AddSession(late)
	if destroyed != 3 || late.State() != session.StateClosed || m.GetSessionByUserID("player") != nil || m.SessionStats().Total != 0 {
		t.Fatal("shutdown did not close admission", destroyed, m.SessionStats())
	}
}

func TestShutdownDuringCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newManager(t)
		s := m.NewSession(newPipe(1))
		m.AddSession(s)
		s.Close()
		entered, release := make(chan struct{}), make(chan struct{})
		m.OnSessionDestroyed(func(*SessionImpl) {
			close(entered)
			<-release
		})
		<-entered
		done := make(chan struct{})
		go func() { m.Close(); close(done) }()
		synctest.Wait()
		late := m.NewSession(newPipe(1))
		m.AddSession(late)
		if late.State() != session.StateClosed || m.GetSession(late.ID()) != nil {
			t.Error("login published after shutdown began")
		}
		close(release)
		<-done
	})
}
