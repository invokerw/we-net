package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

type testDriver struct {
	transport.Driver
	addr net.Addr
}

func (d *testDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.addr = ln.Addr()
	}
	return ln, err
}

type testHandler struct {
	BuiltinHandler
	boot     chan struct{}
	sessions chan businessSession
}
type businessSession struct {
	session.Session
	ctx      context.Context
	p        Principal
	start    func()
	messages chan []byte
	closed   chan error
}

func (s businessSession) Stats() session.Stats { return s.Session.(session.Diagnostics).Stats() }

func (h *testHandler) OnBoot(*Server) { close(h.boot) }
func (h *testHandler) OnOpen(ctx context.Context, s session.Session, p Principal) {
	start := make(chan struct{})
	app := businessSession{s, ctx, p, sync.OnceFunc(func() { close(start) }), make(chan []byte), make(chan error, 1)}
	s.SetContext(app)
	h.sessions <- app
	// Some tests inspect receive quotas before the application starts consuming.
	select {
	case <-start:
	case <-ctx.Done():
	}
}

func (*testHandler) OnMessage(ctx context.Context, s session.Session, payload []byte) error {
	select {
	case s.Context().(businessSession).messages <- payload:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (*testHandler) OnClose(s session.Session, cause error) {
	s.Context().(businessSession).closed <- cause
}

func (s businessSession) receive(ctx context.Context) ([]byte, error) {
	s.start()
	select {
	case payload := <-s.messages:
		return payload, nil
	case err := <-s.closed:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type testServer struct {
	*Server
	ep  string
	pub ed25519.PublicKey
	h   *testHandler
	ctx context.Context
}

func startServer(t testing.TB, opts ...Option) *testServer {
	t.Helper()
	return startServerWithAuth(t, func(_ context.Context, c []byte) (Principal, error) {
		return Principal{TenantID: "t", PlayerID: string(c)}, nil
	}, opts...)
}

func startServerWithAuth(t testing.TB, authenticate Authenticator, opts ...Option) *testServer {
	t.Helper()
	pub, k, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	d := &testDriver{Driver: tcp.New()}
	h := &testHandler{boot: make(chan struct{}), sessions: make(chan businessSession, 1)}
	defaults := []Option{WithServerKey(k), WithDriver(d)}
	if authenticate != nil {
		defaults = append(defaults, WithAuthenticator(authenticate))
	}
	s, err := New([]string{"tcp://127.0.0.1:0"}, h, append(defaults, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(context.Background()) }()
	select {
	case <-h.boot:
	case err := <-done:
		t.Fatalf("Serve: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("no boot")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := s.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-shutdown.Done():
			t.Error("Serve still running")
		}
	})
	return &testServer{s, "tcp://" + d.addr.String(), pub, h, ctx}
}
func (s *testServer) dial(t testing.TB) *protocol.Binding {
	t.Helper()
	l, err := tcp.New().Dial(s.ctx, s.ep)
	if err != nil {
		t.Fatal(err)
	}
	b, err := protocol.ClientBinding(s.ctx, l, transport.SchemeTCP, &secure.ClientPolicy{Pinned: s.pub})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}
func (s *testServer) send(t testing.TB, b *protocol.Binding, req wire.Control) {
	t.Helper()
	if err := b.WriteControl(s.ctx, req); err != nil {
		t.Fatal(err)
	}
}
func (s *testServer) read(t testing.TB, b *protocol.Binding, kind wire.Kind) wire.Control {
	t.Helper()
	f, err := b.ReadCandidate(s.ctx, kind)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func (s *testServer) begin(t testing.TB) (*protocol.Binding, wire.Control) {
	t.Helper()
	b := s.dial(t)
	s.send(t, b, wire.Control{Kind: wire.Open, Mask: wire.AllowNone, MaxPlain: 8192, Credential: []byte("a")})
	ok := s.read(t, b, wire.OpenOK)
	return b, ok
}
func (s *testServer) commit(t testing.TB, b *protocol.Binding, ok wire.Control, ack, replayEnd uint64, flags byte) wire.Control {
	t.Helper()
	s.send(t, b, wire.Control{Kind: wire.Ready, Ack: ack, Epoch: ok.Epoch, ReplayEnd: replayEnd, Flags: flags})
	f := s.read(t, b, wire.ReadyOK)
	if f.Epoch != ok.Epoch || f.Ack != ok.Ack {
		t.Fatal("READY_OK mismatch")
	}
	return f
}
func (s *testServer) openPeer(t testing.TB) (*protocol.Binding, wire.Control, businessSession) {
	t.Helper()
	return s.openPeerWithFlow(t, 0)
}
func (s *testServer) openPeerWithFlow(t testing.TB, flags byte) (*protocol.Binding, wire.Control, businessSession) {
	t.Helper()
	b, ok := s.begin(t)
	if ready := s.commit(t, b, ok, 0, 0, flags); ready.Flags != 0 {
		t.Fatal("new session started paused")
	}
	select {
	case app := <-s.h.sessions:
		if app.ID() != ok.SID {
			t.Fatal("handler got wrong ID")
		}
		return b, ok, app
	case <-s.ctx.Done():
		t.Fatal(s.ctx.Err())
		return nil, ok, businessSession{}
	}
}
func resumeRequest(ok wire.Control) wire.Control {
	return wire.Control{Kind: wire.Resume, SID: ok.SID, Token: ok.Token, Credential: []byte("a")}
}
func (s *testServer) reject(t testing.TB, req wire.Control, want session.Reason) {
	t.Helper()
	b := s.dial(t)
	s.send(t, b, req)
	if r := s.read(t, b, wire.Reject); r.Reason != want {
		t.Fatalf("reject %v, want %v", r.Reason, want)
	}
	b.Close()
}
func until(t testing.TB, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !predicate() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAnonymousResumeChecksToken(t *testing.T) {
	s := startServerWithAuth(t, nil)
	_, ok, app := s.openPeer(t)
	req := resumeRequest(ok)
	req.Token[0] ^= 1
	s.reject(t, req, session.AuthDenied)
	if app.p != (Principal{}) || app.Stats().State != session.StateActive {
		t.Fatal("invalid token disturbed the anonymous session")
	}
}

func TestAuthenticatedTakeover(t *testing.T) {
	s := startServer(t)
	old, ok, app := s.openPeer(t)
	req := resumeRequest(ok)
	wrong := req
	wrong.Token[0] ^= 1
	s.reject(t, wrong, session.AuthDenied)
	wrong = req
	wrong.Credential = []byte("other")
	s.reject(t, wrong, session.AuthDenied)
	wrong = req
	wrong.Ack = 1
	s.reject(t, wrong, session.CursorMismatch)
	wrong = req
	wrong.TxAck = 1
	wrong.TxTried = 2
	s.reject(t, wrong, session.CursorMismatch)
	if app.Stats().State != session.StateActive || app.p.PlayerID != "a" {
		t.Fatal("rejected candidate disturbed owner")
	}
	repl := s.dial(t)
	s.send(t, repl, req)
	one := s.read(t, repl, wire.ResumeOK)
	s.reject(t, req, session.Busy)
	_ = old.WriteControl(s.ctx, wire.Control{Kind: wire.Close, Reason: session.Normal})
	if app.Stats().State != session.StateResuming {
		t.Fatal("stale close changed state")
	}
	if err := app.Send(s.ctx, []byte{9}); err != nil {
		t.Fatal(err)
	}
	repl.Close()
	until(t, func() bool { return app.Stats().State == session.StateDetached })
	if app.ctx.Err() != nil {
		t.Fatal("lost business context")
	}
	repl = s.dial(t)
	s.send(t, repl, req)
	two := s.read(t, repl, wire.ResumeOK)
	if two.Epoch <= one.Epoch || two.TxTried != 0 {
		t.Fatal("epoch/cursor after abort")
	}
	if ready := s.commit(t, repl, two, 0, 0, 0); ready.ReplayEnd != 0 {
		t.Fatal("send during the failed candidate moved the replay boundary", ready)
	}
	s.send(t, repl, wire.Control{Kind: wire.ResumeDone, Epoch: two.Epoch})
	codec, _ := wire.NewDataCodec(8192, s.limits.MaxPlain, wire.None)
	for {
		f, err := repl.ReadActive(s.ctx, codec)
		if err != nil {
			t.Fatal(err)
		}
		if f.Control.Kind == wire.Data {
			if !bytes.Equal(f.Message.Payload, []byte{9}) || f.Message.Seq != 1 {
				t.Fatal(f.Message)
			}
			break
		}
	}
	s.send(t, repl, wire.Control{Kind: wire.Close, Ack: 1, Reason: session.Normal})
	until(t, func() bool { return app.ctx.Err() != nil })
	s.reject(t, req, session.SessionGone)
	until(t, func() bool {
		v := s.Stats()
		return v.ResumeAttempts == 8 && v.ResumeSuccesses == 1 && v.ResumeFailures == 7
	})
}

func TestOfflineEvictionCompetesWithReady(t *testing.T) {
	l := DefaultLimits()
	l.DetachedSessions = 1
	s := startServer(t, WithLimits(l))
	a, oa, first := s.openPeer(t)
	b, ob, second := s.openPeer(t)
	a.Close()
	until(t, func() bool { return s.Stats().DetachedSessions == 1 })
	candidate := s.dial(t)
	s.send(t, candidate, resumeRequest(oa))
	off := s.read(t, candidate, wire.ResumeOK)
	b.Close()
	until(t, func() bool { return first.Stats().State == session.StateClosed })
	if first.ctx.Err() == nil {
		until(t, func() bool { return first.ctx.Err() != nil })
	}
	_ = candidate.WriteControl(s.ctx, wire.Control{Kind: wire.Ready, Epoch: off.Epoch})
	if _, err := candidate.ReadCandidate(s.ctx, wire.ReadyOK); err == nil {
		t.Fatal("evicted READY committed")
	}
	s.reject(t, resumeRequest(oa), session.SessionGone)
	repl := s.dial(t)
	s.send(t, repl, resumeRequest(ob))
	s.commit(t, repl, s.read(t, repl, wire.ResumeOK), 0, 0, 0)
	if v := s.Stats(); v.DetachedEvictions != 1 || v.DetachedBytes != 0 || second.Stats().State != session.StateRecovering || v.ActiveSessions != 1 {
		t.Fatal(v)
	}
}

func TestOfflineGrowthAndGrace(t *testing.T) {
	t.Run("append evicts oldest", func(t *testing.T) {
		l := DefaultLimits()
		l.DetachedBytes = 40 << 10
		s := startServer(t, WithLimits(l))
		a, oa, first := s.openPeer(t)
		b, _, second := s.openPeer(t)
		a.Close()
		until(t, func() bool { return s.Stats().DetachedSessions == 1 })
		b.Close()
		until(t, func() bool { return s.Stats().DetachedSessions == 2 })
		p := make([]byte, 8192)
		for range 2 {
			if err := second.TrySend(p); err != nil {
				t.Fatal(err)
			}
		}
		until(t, func() bool { return first.Stats().State == session.StateClosed })
		s.reject(t, resumeRequest(oa), session.SessionGone)
		st := s.Stats()
		if st.DetachedSessions != 1 || st.DetachedBytes > uint64(l.DetachedBytes) || st.SendBufBytes != 16384 || st.DetachedEvictions != 1 {
			t.Fatal(st)
		}
		_, err := first.receive(s.ctx)
		if !errors.Is(err, session.SessionGone) {
			t.Fatal(err)
		}
	})
	t.Run("candidate cannot extend grace", func(t *testing.T) {
		s := startServer(t, WithGracePeriod(120*time.Millisecond))
		a, ok, app := s.openPeer(t)
		a.Close()
		until(t, func() bool { return app.Stats().State == session.StateDetached })
		r := s.dial(t)
		s.send(t, r, resumeRequest(ok))
		s.read(t, r, wire.ResumeOK)
		select {
		case <-app.ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("grace not enforced during READY")
		}
		s.reject(t, resumeRequest(ok), session.SessionGone)
		if st := s.Stats(); st.DetachedBytes != 0 || st.DetachedEvictions != 0 {
			t.Fatal(st)
		}
	})
}

func TestAdmissionTimeoutAndRelease(t *testing.T) {
	for _, which := range []string{"per IP handshakes", "all handshakes", "per IP connections"} {
		t.Run(which, func(t *testing.T) {
			l := DefaultLimits()
			l.HandshakeTimeout = 200 * time.Millisecond
			switch which {
			case "per IP handshakes":
				l.HandshakesPerIP = 1
			case "all handshakes":
				l.Handshakes = 1
			case "per IP connections":
				l.ConnectionsPerIP = 1
			}
			s := startServer(t, WithLimits(l))
			var held transport.Link
			if which == "per IP connections" {
				first, _, _ := s.openPeer(t)
				until(t, func() bool { return s.Stats().HandshakesInFlight == 0 })
				rejected, err := tcp.New().Dial(s.ctx, s.ep)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = protocol.ClientBinding(s.ctx, rejected, transport.SchemeTCP, &secure.ClientPolicy{Pinned: s.pub}); err == nil {
					t.Fatal("exceeded connection limit")
				}
				first.Close()
			} else {
				var err error
				held, err = tcp.New().Dial(s.ctx, s.ep)
				if err != nil {
					t.Fatal(err)
				}
				defer held.Close()
				until(t, func() bool { return s.Stats().HandshakesInFlight == 1 })
				rejected, err := tcp.New().Dial(s.ctx, s.ep)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = protocol.ClientBinding(s.ctx, rejected, transport.SchemeTCP, &secure.ClientPolicy{Pinned: s.pub}); err == nil {
					t.Fatal("exceeded handshake limit")
				}
				limitCtx, cancel := context.WithTimeout(s.ctx, time.Second)
				defer cancel()
				if hello, err := held.ReadRecord(limitCtx); err != nil || !bytes.HasPrefix(hello, []byte{'W', 'N', 4, 1}) {
					t.Fatal("missing SERVER_HELLO", err)
				}
				// Withhold KEY_REQ. The original handshake deadline must still apply.
				if _, err = held.ReadRecord(limitCtx); err == nil || limitCtx.Err() != nil {
					t.Fatal("candidate missed handshake deadline", err)
				}
			}
			until(t, func() bool {
				s.admission.mu.Lock()
				defer s.admission.mu.Unlock()
				return len(s.admission.ips) == 0 && s.admission.handshakes == 0
			})
			s.openPeer(t)
		})
	}
	t.Run("authentication deadline", func(t *testing.T) {
		l := DefaultLimits()
		l.AuthTimeout = 30 * time.Millisecond
		l.HandshakeTimeout = time.Second
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		authenticate := func(ctx context.Context, _ []byte) (Principal, error) {
			<-ctx.Done()
			return Principal{}, errors.New("private provider error")
		}
		s := startServerWithAuth(t, authenticate, WithLimits(l), WithLogger(logger))
		s.reject(t, wire.Control{Kind: wire.Open, Mask: wire.AllowNone, MaxPlain: 8, Credential: []byte("private-credential")}, session.AuthDenied)
		if err := s.Shutdown(s.ctx); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), "private") || !strings.Contains(logs.String(), session.AuthDenied.Error()) {
			t.Fatal("failure log must contain only the public reason")
		}
	})
	t.Run("control bucket", func(t *testing.T) {
		l := DefaultLimits()
		l.ControlRate = 1
		l.ControlBurst = 3
		s := startServer(t, WithLimits(l))
		a, _, app := s.openPeer(t)
		s.send(t, a, wire.Control{Kind: wire.ACK})
		s.send(t, a, wire.Control{Kind: wire.ACK})
		until(t, func() bool { return app.Stats().State == session.StateDetached })
		if app.ctx.Err() != nil {
			t.Fatal("rate limit closed logical session")
		}
	})
}

func TestFailedListenRollsBack(t *testing.T) {
	d := &testDriver{Driver: tcp.New()}
	h := &testHandler{boot: make(chan struct{})}
	listen := []string{"tcp://127.0.0.1:0", "tcp://127.0.0.1:0/invalid"}
	s, err := New(listen, h, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Serve(t.Context()); err == nil {
		t.Fatal("Serve succeeded")
	}
	select {
	case <-h.boot:
		t.Fatal("partial OnBoot")
	default:
	}
	ln, err := net.Listen("tcp", d.addr.String())
	if err != nil {
		t.Fatal("first listener still open", err)
	}
	ln.Close()
}

func TestResumeAcrossDataAndAckCuts(t *testing.T) {
	for _, tc := range []struct {
		name             string
		delivered, acked bool
	}{{"before DATA", false, false}, {"after DATA before ACK", true, false}, {"after ACK", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultLimits()
			limits.ReceiveMessages = 1
			s := startServer(t, WithLimits(limits))
			old, ok, app := s.openPeer(t)
			codec, _ := wire.NewDataCodec(8192, limits.MaxPlain, wire.None)
			body, _ := codec.Prepare([]byte{11})
			if err := app.Session.(session.BatchSender).SendBatch(s.ctx, [][]byte{{21}, {22}}); err != nil {
				t.Fatal(err)
			}
			until(t, func() bool { return app.Stats().Inflight == 2 })
			var peerRx uint64
			if tc.delivered {
				if err := old.WriteData(s.ctx, body, 1, 0); err != nil {
					t.Fatal(err)
				}
				until(t, func() bool { return app.Stats().Received == 1 })
				for peerRx == 0 {
					f, err := old.ReadActive(s.ctx, codec)
					if err != nil {
						t.Fatal(err)
					}
					if f.Control.Kind == wire.Data {
						peerRx = f.Message.Seq
						if peerRx != 1 || !bytes.Equal(f.Message.Payload, []byte{21}) {
							t.Fatal(f.Message)
						}
					}
				}
			}
			if tc.acked {
				s.send(t, old, wire.Control{Kind: wire.ACK, Ack: peerRx})
				until(t, func() bool { return app.Stats().Acked == 1 })
			}
			old.Close()
			until(t, func() bool { return app.Stats().State == session.StateDetached })
			if err := app.TrySend([]byte{23}); err != nil {
				t.Fatal(err)
			}
			next := s.dial(t)
			req := resumeRequest(ok)
			req.Ack = peerRx
			req.TxTried = 1
			s.send(t, next, req)
			reply := s.read(t, next, wire.ResumeOK)
			if reply.Ack != peerRx || reply.TxTried != 2 {
				t.Fatal("incorrect frozen watermarks")
			}
			ready := s.commit(t, next, reply, peerRx, 1, 0)
			if ready.ReplayEnd != 3 {
				t.Fatalf("server replay end = %d", ready.ReplayEnd)
			}
			if (ready.Flags == wire.Paused) != tc.delivered {
				t.Fatal("incorrect READY_OK receive flow", ready.Flags)
			}
			if !tc.delivered {
				if err := next.WriteData(s.ctx, body, 1, peerRx); err != nil {
					t.Fatal(err)
				}
			}
			first, err := app.receive(s.ctx)
			if err != nil || !bytes.Equal(first, []byte{11}) {
				t.Fatal(first, err)
			}
			// Wait for the receiver to reopen its single slot before the next DATA.
			resumedFlow, done := false, false
			for peerRx < 3 || !resumedFlow || !done {
				frame, err := next.ReadActive(s.ctx, codec)
				if err != nil {
					t.Fatal(err)
				}
				switch frame.Control.Kind {
				case wire.ResumeDone:
					if peerRx != 3 || frame.Control.Ack != 1 || frame.Control.Epoch != reply.Epoch {
						t.Fatal("invalid RESUME_DONE")
					}
					done = true
				case wire.ACK:
					if frame.Control.Ack == 1 && frame.Control.Flags == 0 {
						resumedFlow = true
					}
				case wire.Data:
					peerRx++
					if frame.Message.Seq != peerRx || !bytes.Equal(frame.Message.Payload, []byte{20 + byte(peerRx)}) {
						t.Fatal("duplicate or missing message", frame.Message, peerRx)
					}
				}
			}
			s.send(t, next, wire.Control{Kind: wire.ResumeDone, Ack: peerRx, Epoch: reply.Epoch})
			if err := next.WriteData(s.ctx, body, 2, peerRx); err != nil {
				t.Fatal(err)
			}
			second, err := app.receive(s.ctx)
			if err != nil || !bytes.Equal(second, []byte{11}) {
				t.Fatal(second, err)
			}
			until(t, func() bool { return app.Stats().Acked == 3 })
		})
	}
}

func TestShutdownDeadlineWakesSendersAndRevokes(t *testing.T) {
	l := DefaultLimits()
	l.SendMessages = 1
	s := startServer(t, WithLimits(l))
	raw, _, app := s.openPeerWithFlow(t, wire.Paused)
	if err := app.TrySend(nil); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan error, 1)
	go func() { blocked <- app.Send(s.ctx, nil) }()
	drain, cancel := context.WithCancel(s.ctx)
	defer cancel()
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- s.Shutdown(drain) }()
	if err := <-blocked; !errors.Is(err, session.Shutdown) {
		t.Fatal(err)
	}
	go func() { second <- s.Shutdown(s.ctx) }()
	select {
	case <-first:
		t.Fatal("ignored outstanding ACK")
	default:
	}
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if st := app.Stats(); st.Acked != 0 || st.CloseReason != session.Shutdown || app.ctx.Err() == nil {
		t.Fatal(st, app.ctx.Err())
	}
	for {
		f, err := raw.ReadActive(s.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if f.Control.Kind == wire.Close {
			if f.Control.Reason != session.Shutdown {
				t.Fatal(f.Control.Reason)
			}
			break
		}
	}
	if st := s.Stats(); st.ActiveSessions+st.DetachedSessions+st.HandshakesInFlight+st.SendBufBytes != 0 {
		t.Fatal(st)
	}
}
