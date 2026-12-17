package client

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

// Hide the server's terminal CLOSE from the real client. The next RESUME
// must discover that the overloaded session has already been retired.
type lostOverflowClose struct{ transport.Link }

func (l lostOverflowClose) ReadRecord(ctx context.Context) ([]byte, error) {
	b, err := l.Link.ReadRecord(ctx)
	if err == nil && len(b) != 0 && wire.Kind(b[0]) == wire.Close {
		return nil, net.ErrClosed
	}
	return b, err
}

func TestServerOverflowRevokesSession(t *testing.T) {
	for _, tc := range []struct {
		name      string
		loseClose bool
		cause     session.Reason
		dials     uint64
	}{{"delivered", false, session.ReceiveQueueFull, 1}, {"lost", true, session.SessionGone, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			limits := server.DefaultLimits()
			limits.ReceiveMessages = 1
			var log bytes.Buffer
			svc := startServiceWithOptions(t, nil, func(h *serviceHandler) {
				h.open = func(ctx context.Context, _ session.Session) { <-ctx.Done() }
			}, []server.Option{server.WithLimits(limits), server.WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, tcp.New())
			d := &dialDriver{Driver: tcp.New(), wrap: func(n int, l transport.Link) transport.Link {
				if n == 1 && tc.loseClose {
					return lostOverflowClose{l}
				}
				return l
			}}
			c, events, obs := newPeer(t, svc, d)
			s, err := c.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			waitEvent(t, ctx, events, "OnOpen")
			if err := s.Send(ctx, []byte("first-private-message")); err != nil {
				t.Fatal(err)
			}
			awaitAck(t, ctx, s.(session.Diagnostics), 1)
			if err := s.Send(ctx, []byte("next-private-message")); err != nil {
				t.Fatal(err)
			}
			if tc.loseClose {
				waitEvent(t, ctx, events, "OnDisconnect")
			}
			waitEvent(t, ctx, events, "OnClose")
			if got := obs.get(s).closeCause(ctx); got != tc.cause {
				t.Fatal(got)
			}
			r := receiveSession(t, ctx, svc.h)
			if err := r.closeCause(ctx); err != session.ReceiveQueueFull {
				t.Fatal(err)
			}
			if st := r.Stats(); st.Received != 1 || st.RecvBufBytes != 0 || st.State != session.StateClosed {
				t.Fatal(st)
			}
			if st := c.Stats(); st.DialAttempts != tc.dials || st.ResumeSuccesses != 0 {
				t.Fatal(st)
			}
			if st := svc.s.Stats(); st.ActiveSessions+st.DetachedSessions != 0 {
				t.Fatal(st)
			}
			if err := svc.s.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			line := log.String()
			if strings.Count(line, "level=WARN") != 1 || !strings.Contains(line, "received=1 rejected=2") || strings.Contains(line, "private-message") {
				t.Fatal(line)
			}
		})
	}
}
