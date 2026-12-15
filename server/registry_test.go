package server

import (
	"context"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// No reaper runs here. Calling Server.Stats would itself reconcile the
// registry and hide a missing synchronous check in one of the send paths.
func TestOfflineSendReconcilesBeforeReturn(t *testing.T) {
	for _, phase := range []string{"detached", "resuming"} {
		for _, method := range []string{"Send", "TrySend", "SendBatch"} {
			t.Run(phase+"/"+method, func(t *testing.T) {
				var r sessionRegistry
				l := DefaultLimits()
				r.init(l, time.Minute, BuiltinHandler{})
				codec, err := wire.NewDataCodec(l.MaxPlain, l.MaxPlain, wire.None)
				if err != nil {
					t.Fatal(err)
				}
				e, err := protocol.NewEngine(session.ID{1}, l.Limits, codec, r.sendBudget, r.recvBudget)
				if err != nil {
					t.Fatal(err)
				}
				defer e.Close(t.Context())
				r.register(&entry{engine: e})
				e.Abandon(nil)
				if phase == "resuming" {
					if _, err := e.Reserve(wire.Control{}); err != nil {
						t.Fatal(err)
					}
				}
				r.checkOffline()
				if r.offline.count != 1 || r.bytes == 0 {
					t.Fatal("missing offline session")
				}
				r.limits.DetachedBytes = r.bytes
				var s session.Session = newServerSession(e, &r)
				payload := []byte("over budget")
				switch method {
				case "Send":
					err = s.Send(t.Context(), payload)
				case "TrySend":
					err = s.TrySend(payload)
				case "SendBatch":
					err = s.(session.BatchSender).SendBatch(t.Context(), [][]byte{payload, payload})
				}
				if err != nil {
					t.Fatal(err)
				}
				if r.offline.count != 0 || r.bytes != 0 || r.totals.DetachedEvictions != 1 || r.sendBudget.Used() != 0 {
					t.Fatalf("%d offline, %d held, %d evictions, %d send bytes", r.offline.count, r.bytes, r.totals.DetachedEvictions, r.sendBudget.Used())
				}
				if s.(session.Diagnostics).Stats().CloseReason != session.SessionGone || len(r.changes.Take()) != 0 {
					t.Fatal("eviction did not retire the session")
				}
			})
		}
	}
}

type admissionObserver struct {
	EventHandler
	server *Server
	counts chan uint64
}

func (h *admissionObserver) OnOpen(ctx context.Context, s session.Session, p Principal) {
	h.counts <- h.server.Stats().HandshakesInFlight
	h.EventHandler.OnOpen(ctx, s, p)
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
	s.commit(t, link, reply, 0, 0, 0)
	select {
	case n := <-counts:
		if n != 0 {
			t.Fatalf("inside OnOpen: %d handshakes", n)
		}
	case <-s.ctx.Done():
		t.Fatal(s.ctx.Err())
	}
}
