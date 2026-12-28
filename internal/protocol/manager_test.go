package protocol

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func TestManagerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManager(ManagerConfig{HeartbeatInterval: time.Second, HeartbeatTimeout: 2 * time.Second,
			ReconnectTimeout: 3 * time.Second, Handler: session.BuiltinHandler{}, Limits: session.DefaultLimits(), MaxPlain: 8192})
		m.Start()
		m.Start()
		defer m.Close()
		ctx := t.Context()
		s, token := m.NewSession("player", "data")
		if m.GetSession(s.ID()) != nil || m.GetSessionByUserID("player") != nil || m.SessionStats().Total != 0 {
			t.Fatal("published before registration")
		}
		if old, err := m.AddSession(ctx, s, pipe{}); err != nil || old != nil {
			t.Fatal(old, err)
		}
		synctest.Wait()
		if st := m.SessionStats(); st.Total != 1 || st.Connected != 1 || st.AuthSuccesses != 1 || s.Context() != "data" {
			t.Fatal(st)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if st := m.SessionStats(); st.Disconnected != 1 || st.Connected != 0 || m.GetSessionByUserID("player") != s {
			t.Fatal(st)
		}
		replied, err := m.ResumeWithHandshake(ctx, pipe{}, token, 0, func(ack uint32) error {
			if m.GetSession(s.ID()) != s || ack != 0 {
				t.Fatal("invalid resume")
			}
			return nil
		})
		if !replied || err != nil || m.SessionStats().ResumeSuccesses != 1 {
			t.Fatal(err, m.SessionStats())
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if st := m.SessionStats(); st.Total != 0 || m.GetSession(s.ID()) != nil || m.GetSessionByUserID("player") != nil {
			t.Fatal("expired session still indexed", st)
		}
		m.Close()
		if _, err := m.AddSession(ctx, s, pipe{}); !errors.Is(err, session.Shutdown) {
			t.Fatal("manager reopened after shutdown", err)
		}
	})
}

func TestManagerReplacementAndShutdown(t *testing.T) {
	m := NewManager(ManagerConfig{Handler: session.BuiltinHandler{}, Limits: session.DefaultLimits(), HeartbeatTimeout: time.Second})
	defer m.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	old, token := m.NewSession("player", nil)
	if _, err := m.AddSession(ctx, old, pipe{}); err != nil {
		t.Fatal(err)
	}
	defer old.RequestClose()
	next, _ := m.NewSession("player", nil)
	prev, err := m.AddSession(ctx, next, pipe{})
	if err != nil || prev != old || m.GetSession(old.ID()) != nil || m.GetSessionByUserID("player") != next {
		t.Fatal("non-atomic replacement", err)
	}
	if replied, err := m.ResumeWithHandshake(ctx, pipe{}, token, 0, nil); replied || !errors.Is(err, session.SessionGone) {
		t.Fatal("replaced credential still accepted", err)
	}
	if err := prev.Close(ctx); err != nil || m.GetSessionByUserID("player") != next {
		t.Fatal("stale removal deleted replacement", err)
	}
	m.Close()
	if next.State() != session.StateClosed || m.GetSessionByUserID("player") != nil || m.SessionStats().Total != 0 {
		t.Fatal("unfinished shutdown", m.SessionStats())
	}
}

func TestManagerReplayFailureAfterResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManager(ManagerConfig{Handler: session.BuiltinHandler{}, HeartbeatTimeout: 5 * time.Second, ReconnectTimeout: 5 * time.Second, MaxPlain: 8192})
		defer m.Close()
		old := pipe{out: make(chan []byte, 3)}
		s, token := m.NewSession("player", nil)
		if _, err := m.AddSession(t.Context(), s, old); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if err := s.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			read(t, old.out)
		}
		s.failed(activeBinding(s), io.EOF)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		// 响应和第二条 APP 写成功，第三条阻塞至本次握手超时。
		partial := pipe{out: make(chan []byte, 2)}
		replied, err := m.ResumeWithHandshake(ctx, partial, token, 1, func(ack uint32) error {
			return WriteControl(ctx, partial, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{Success: true, ServerAck: ack})
		})
		if !replied || !errors.Is(err, context.DeadlineExceeded) || m.SessionStats().ResumeSuccesses != 0 {
			t.Fatal("unexpected resume result", replied, err, m.SessionStats())
		}
		if read(t, partial.out).Type != pb.PacketType_PACKET_SESSION || read(t, partial.out).Seq != 2 {
			t.Fatal("unexpected handshake or replay order")
		}
		if st := s.Stats(); st.State != session.StateDetached || st.Generation != 1 || st.Acked != 0 || s.sendBuffer.Size() != 3 {
			t.Fatal("failed candidate committed progress", st)
		}
		next := pipe{out: make(chan []byte, 2)}
		_, err = m.ResumeWithHandshake(t.Context(), next, token, 1, nil)
		if err != nil || s.Stats().Acked != 1 || len(next.out) != 2 || m.SessionStats().ResumeSuccesses != 1 {
			t.Fatal("retry did not finish synchronously", err, s.Stats())
		}
		if read(t, next.out).Seq != 2 || read(t, next.out).Seq != 3 {
			t.Fatal("lost replay suffix")
		}
	})
}
