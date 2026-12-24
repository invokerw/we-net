package server

import (
	"context"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 此处不启动回收协程，手动推进注册表时钟以测试会话恰好到期的情形。
func TestOfflineSendsAndExpiry(t *testing.T) {
	for _, phase := range []string{"detached", "resuming"} {
		t.Run(phase, func(t *testing.T) {
			var r sessionRegistry
			l := DefaultLimits()
			r.init(l, BuiltinHandler{})
			codec, err := wire.NewDataCodec(l.MaxPlain, wire.None)
			if err != nil {
				t.Fatal(err)
			}
			e, err := protocol.NewEngine(session.ID{1}, l.Limits, codec)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close(t.Context())
			token, digest := secure.NewToken()
			r.register(&entry{engine: e, epoch: 1, digest: digest})
			e.Subscribe(r.changes)
			e.Detach()
			deadline := e.Status().Offline.Add(l.GracePeriod)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if phase == "resuming" {
				req := wire.Control{Kind: wire.Resume, SID: e.ID(), Token: token}
				if _, _, err := r.reserveResume(ctx, cancel, protocol.Offer{}, req); err != nil {
					t.Fatal(err)
				}
			}
			if st := r.stats(); st.DetachedSessions != 1 {
				t.Fatal(st)
			}
			s := e.Session()
			p := []byte("msg")
			if err := s.Send(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			if err := s.TrySend(p); err != nil {
				t.Fatal(err)
			}
			if err := s.SendBatch(t.Context(), [][]byte{p, p}); err != nil {
				t.Fatal(err)
			}
			if len(r.changes.Take()) != 0 {
				t.Fatal("offline sends signaled a lifecycle change")
			}
			r.reconcile(deadline.Add(-time.Nanosecond))
			if st := r.stats(); st.DetachedSessions != 1 || st.SendBufBytes != 12 {
				t.Fatal(st)
			}
			r.reconcile(deadline)
			if phase == "resuming" && ctx.Err() != context.Canceled {
				t.Fatal("expired reservation is still waiting for READY")
			}
			if st := r.stats(); st.DetachedSessions != 0 || st.SendBufBytes != 0 || s.Stats().CloseReason != session.SessionGone {
				t.Fatal(st, s.Stats())
			}
		})
	}
}

type admissionObserver struct {
	EventHandler
	server *Server
	counts chan uint64
}

func (h *admissionObserver) OnOpen(ctx context.Context, s session.Session) {
	h.counts <- h.server.Stats().HandshakesInFlight
	h.EventHandler.OnOpen(ctx, s)
}

func TestCommitReleasesSlotBeforeOnOpen(t *testing.T) {
	counts := make(chan uint64, 1)
	s := startServer(t, func(s *Server) error {
		s.handler = &admissionObserver{EventHandler: s.handler, server: s, counts: counts}
		return nil
	})
	link, reply := s.begin(t)
	if n := s.Stats().HandshakesInFlight; n != 1 {
		t.Fatalf("before READY: %d handshakes", n)
	}
	s.commit(t, link, reply, 0)
	select {
	case n := <-counts:
		if n != 0 {
			t.Fatalf("inside OnOpen: %d handshakes", n)
		}
	case <-s.ctx.Done():
		t.Fatal(s.ctx.Err())
	}
}
