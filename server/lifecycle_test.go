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
	start    func()
	messages chan []byte
	closed   chan error
}

func (s businessSession) Stats() session.Stats { return s.Session.(session.Diagnostics).Stats() }

func (h *testHandler) OnBoot(*Server) { close(h.boot) }
func (h *testHandler) OnOpen(ctx context.Context, s session.Session) {
	start := make(chan struct{})
	app := businessSession{s, ctx, sync.OnceFunc(func() { close(start) }), make(chan []byte), make(chan error, 1)}
	s.SetContext(app)
	h.sessions <- app
	// 部分测试需要在应用开始消费消息前检查接收缓冲区。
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
	pub, k, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	d := &testDriver{Driver: tcp.New()}
	h := &testHandler{boot: make(chan struct{}), sessions: make(chan businessSession, 1)}
	defaults := []Option{WithServerKey(k), WithDriver(d)}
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
	s.send(t, b, wire.Control{Kind: wire.Open})
	ok := s.read(t, b, wire.OpenOK)
	return b, ok
}
func (s *testServer) commit(t testing.TB, b *protocol.Binding, ok wire.Control, ack, replayEnd uint64) wire.Control {
	t.Helper()
	s.send(t, b, wire.Control{Kind: wire.Ready, Ack: ack, Epoch: ok.Epoch, ReplayEnd: replayEnd})
	f := s.read(t, b, wire.ReadyOK)
	if f.Epoch != ok.Epoch || f.Ack != ok.Ack {
		t.Fatal("READY_OK mismatch")
	}
	return f
}
func (s *testServer) openPeer(t testing.TB) (*protocol.Binding, wire.Control, businessSession) {
	t.Helper()
	b, ok := s.begin(t)
	if ready := s.commit(t, b, ok, 0, 0); ready.Flags != 0 {
		t.Fatal("unexpected READY_OK flags")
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
	return wire.Control{Kind: wire.Resume, SID: ok.SID, Token: ok.Token}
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

func TestResumeChecksToken(t *testing.T) {
	s := startServer(t)
	_, ok, app := s.openPeer(t)
	req := resumeRequest(ok)
	req.Token[0] ^= 1
	s.reject(t, req, session.AuthDenied)
	if app.Stats().State != session.StateActive {
		t.Fatal("invalid token disturbed the active session")
	}
}

func TestResumeTakeover(t *testing.T) {
	s := startServer(t)
	old, ok, app := s.openPeer(t)
	req := resumeRequest(ok)
	wrong := req
	wrong.Token[0] ^= 1
	s.reject(t, wrong, session.AuthDenied)
	wrong = req
	wrong.Ack = 1
	s.reject(t, wrong, session.CursorMismatch)
	wrong = req
	wrong.TxAck = 1
	wrong.TxTried = 2
	s.reject(t, wrong, session.CursorMismatch)
	if app.Stats().State != session.StateActive {
		t.Fatal("rejected candidate disturbed owner")
	}
	repl := s.dial(t)
	s.send(t, repl, req)
	one := s.read(t, repl, wire.ResumeOK)
	s.reject(t, req, session.Busy)
	_ = old.WriteControl(s.ctx, wire.Control{Kind: wire.Close, Reason: session.Normal})
	if app.Stats().State != session.StateDetached {
		t.Fatal("stale close changed state")
	}
	if err := app.Send(s.ctx, []byte{9}); err != nil {
		t.Fatal(err)
	}
	repl.Close()
	until(t, func() bool { return s.Stats().HandshakesInFlight == 0 })
	if app.ctx.Err() != nil {
		t.Fatal("lost business context")
	}
	repl = s.dial(t)
	s.send(t, repl, req)
	two := s.read(t, repl, wire.ResumeOK)
	if two.Epoch <= one.Epoch || two.TxTried != 0 {
		t.Fatal("epoch/cursor after abort")
	}
	if ready := s.commit(t, repl, two, 0, 0); ready.ReplayEnd != 0 {
		t.Fatal("send during the failed candidate moved the replay boundary", ready)
	}
	s.send(t, repl, wire.Control{Kind: wire.ResumeDone, Epoch: two.Epoch})
	codec, _ := wire.NewDataCodec(s.limits.MaxPlain, wire.None)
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
		return v.ResumeAttempts == 7 && v.ResumeSuccesses == 1 && v.ResumeFailures == 6
	})
}

func TestResumeRejectsTruncatedReplay(t *testing.T) {
	s := startServer(t)
	old, open, app := s.openPeer(t)
	old.Close()
	until(t, func() bool { return app.Stats().State == session.StateDetached })
	link := s.dial(t)
	req := resumeRequest(open)
	req.TxTried = 3
	s.send(t, link, req)
	s.commit(t, link, s.read(t, link, wire.ResumeOK), 0, req.TxTried)
	codec, _ := wire.NewDataCodec(s.limits.MaxPlain, wire.None)
	body, _ := codec.EncodeBody([]byte("first"))
	if err := link.WriteData(s.ctx, body, 1, 0); err != nil {
		t.Fatal(err)
	}
	if msg, err := app.receive(s.ctx); err != nil || string(msg) != "first" {
		t.Fatal(msg, err)
	}
	link.Close()
	until(t, func() bool { return app.Stats().State == session.StateDetached })
	req.TxTried = 1
	s.reject(t, req, session.CursorMismatch)
	if st := app.Stats(); st.State != session.StateDetached || st.Received != 1 {
		t.Fatal(st)
	}
}

func TestOfflineExpiryCompetesWithReady(t *testing.T) {
	l := DefaultLimits()
	l.GracePeriod = 200 * time.Millisecond
	s := startServer(t, WithLimits(l))
	a, oa, first := s.openPeer(t)
	a.Close()
	until(t, func() bool { return s.Stats().DetachedSessions == 1 })
	candidate := s.dial(t)
	s.send(t, candidate, resumeRequest(oa))
	off := s.read(t, candidate, wire.ResumeOK)
	select {
	case <-first.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("grace not enforced during READY")
	}
	_ = candidate.WriteControl(s.ctx, wire.Control{Kind: wire.Ready, Epoch: off.Epoch})
	if _, err := candidate.ReadCandidate(s.ctx, wire.ReadyOK); err == nil {
		t.Fatal("expired READY committed")
	}
	s.reject(t, resumeRequest(oa), session.SessionGone)
	if v := s.Stats(); v.DetachedSessions+v.ActiveSessions+v.SendBufBytes+v.RecvBufBytes != 0 {
		t.Fatal(v)
	}
}

func TestOfflineGrowthKeepsOtherSessions(t *testing.T) {
	s := startServer(t)
	a, oa, first := s.openPeer(t)
	b, _, second := s.openPeer(t)
	a.Close()
	until(t, func() bool { return s.Stats().DetachedSessions == 1 })
	b.Close()
	until(t, func() bool { return s.Stats().DetachedSessions == 2 })
	p := make([]byte, s.limits.MaxPlain)
	for range s.limits.SendMessages {
		if err := second.TrySend(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := second.TrySend(p); err != session.ErrWouldBlock {
		t.Fatal(err)
	}
	if st := s.Stats(); st.DetachedSessions != 2 || st.SendBufBytes != uint64(len(p)*s.limits.SendMessages) {
		t.Fatal(st)
	}
	repl := s.dial(t)
	s.send(t, repl, resumeRequest(oa))
	s.commit(t, repl, s.read(t, repl, wire.ResumeOK), 0, 0)
	until(t, func() bool { return first.Stats().State == session.StateRecovering })
	if v := s.Stats(); v.DetachedSessions != 1 || v.ActiveSessions != 1 || first.Stats().State != session.StateRecovering {
		t.Fatal(v)
	}
}

func TestZeroGraceDisablesResume(t *testing.T) {
	l := DefaultLimits()
	l.GracePeriod = 0
	s := startServer(t, WithLimits(l))
	b, ok, app := s.openPeer(t)
	if b.GraceMS != 0 {
		t.Fatal(b.GraceMS)
	}
	s.reject(t, resumeRequest(ok), session.SessionGone)
	if st := app.Stats(); st.State != session.StateActive {
		t.Fatal("disabled takeover interrupted a live session", st)
	}
	b.Close()
	until(t, func() bool { return app.Stats().State == session.StateClosed })
	s.reject(t, resumeRequest(ok), session.SessionGone)
	if v := s.Stats(); v.DetachedSessions != 0 {
		t.Fatal(v)
	}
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
				if hello, err := held.ReadRecord(limitCtx); err != nil || !bytes.HasPrefix(hello, []byte{'W', 'N', 9, 1}) {
					t.Fatal("missing SERVER_HELLO", err)
				}
				// 暂不发送 KEY_REQ，验证原握手截止时间仍然生效。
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
	t.Run("resume token redaction", func(t *testing.T) {
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		s := startServer(t, WithLogger(logger))
		peer, ok, _ := s.openPeer(t)
		req := resumeRequest(ok)
		copy(req.Token[:], "private-token")
		s.reject(t, req, session.AuthDenied)
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(s.ctx) }()
		if f, err := peer.ReadActive(s.ctx, nil); err != nil || f.Control.Kind != wire.Close || f.Control.Reason != session.Shutdown {
			t.Fatal(f, err)
		}
		s.send(t, peer, wire.Control{Kind: wire.CloseOK})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if strings.Contains(logs.String(), "private") || !strings.Contains(logs.String(), session.AuthDenied.Error()) {
			t.Fatal("failure log must contain only the public reason")
		}
	})
}

func TestSendDuringPongBurst(t *testing.T) {
	s := startServer(t)
	peer, _, app := s.openPeer(t)
	payload := []byte("queued")
	if err := app.TrySend(payload); err != nil {
		t.Fatal(err)
	}
	for i := range 1024 {
		s.send(t, peer, wire.Control{Kind: wire.Pong, PingID: uint64(i + 1)})
	}

	codec, _ := wire.NewDataCodec(s.limits.MaxPlain, wire.None)
	f, err := peer.ReadActive(s.ctx, codec)
	if err != nil {
		t.Fatal(err)
	}
	if f.Control.Kind != wire.Data || !bytes.Equal(f.Message.Payload, payload) {
		t.Fatalf("unexpected frame after PONG burst: %+v", f)
	}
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
			codec, _ := wire.NewDataCodec(limits.MaxPlain, wire.None)
			body, _ := codec.EncodeBody([]byte{11})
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
				s.send(t, old, wire.Control{Kind: wire.Ping, PingID: 1, Ack: peerRx})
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
			ready := s.commit(t, next, reply, peerRx, 1)
			if ready.ReplayEnd != 2 {
				t.Fatalf("server replay end = %d", ready.ReplayEnd)
			}
			if ready.Flags != 0 {
				t.Fatal("incorrect READY_OK flags", ready.Flags)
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
			done := false
			for peerRx < 3 {
				frame, err := next.ReadActive(s.ctx, codec)
				if err != nil {
					t.Fatal(err)
				}
				switch frame.Control.Kind {
				case wire.ResumeDone:
					if done || peerRx != 2 || frame.Control.Ack != 1 || frame.Control.Epoch != reply.Epoch {
						t.Fatal("invalid RESUME_DONE")
					}
					done = true
					s.send(t, next, wire.Control{Kind: wire.ResumeDone, Ack: peerRx, Epoch: reply.Epoch})
				case wire.Data:
					peerRx++
					if (peerRx == 3 && !done) || frame.Message.Seq != peerRx || !bytes.Equal(frame.Message.Payload, []byte{20 + byte(peerRx)}) {
						t.Fatal("premature, duplicate or missing message", frame.Message, peerRx)
					}
				}
			}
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

func TestShutdownDeadlineRejectsSendersAndRevokes(t *testing.T) {
	l := DefaultLimits()
	l.SendMessages = 1
	s := startServer(t, WithLimits(l))
	raw, _, app := s.openPeer(t)
	if err := app.TrySend(nil); err != nil {
		t.Fatal(err)
	}
	// 消息在首次写出前就已离开待发队列，无需等待 ACK。
	// 暂不回复 CLOSE_OK，让停服流程继续等待关闭握手。
	codec, _ := wire.NewDataCodec(l.MaxPlain, wire.None)
	if f, err := raw.ReadActive(s.ctx, codec); err != nil || f.Message.Seq != 1 {
		t.Fatal(f, err)
	}
	drain, cancel := context.WithCancel(s.ctx)
	defer cancel()
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- s.Shutdown(drain) }()
	until(t, func() bool {
		s.sessions.mu.Lock()
		defer s.sessions.mu.Unlock()
		return s.sessions.stopping
	})
	if err := app.Send(s.ctx, nil); !errors.Is(err, session.Shutdown) {
		t.Fatal(err)
	}
	go func() { second <- s.Shutdown(s.ctx) }()
	select {
	case <-first:
		t.Fatal("shutdown returned before CLOSE_OK")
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
