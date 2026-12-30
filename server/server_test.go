package server

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

const endpoint = "tcp://127.0.0.1:0"

func serve(t *testing.T, h *observer, opts ...Option) (*Server, string) {
	t.Helper()
	opts = append(opts, WithCallbacks(ServerCallbacks{
		OnSessionNew:       func(s session.Session) { h.opened <- s },
		OnSessionDestroyed: func(s session.Session) { h.closed <- s },
		OnMessage:          h.onMessage,
	}))
	srv, err := New([]string{endpoint}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return srv, startServer(t, srv)
}

func startServer(t *testing.T, srv *Server) string {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil || srv.Stats().Sessions != 0 {
			t.Error(err, srv.Stats())
		}
	})
	return "tcp://" + srv.ListenAddrs()[0]
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(4 * time.Second):
		t.Fatal("event timed out")
		var zero T
		return zero
	}
}

type observer struct {
	opened, closed chan session.Session
	messages       chan message
}

type message struct {
	id      uint16
	payload []byte
}

func (h *observer) onMessage(_ session.Session, id uint16, payload []byte) {
	h.messages <- message{id, payload}
}

func observe() *observer {
	return &observer{opened: make(chan session.Session, 4), closed: make(chan session.Session, 4), messages: make(chan message, 4)}
}

func waitState(t *testing.T, s session.Session, state session.State) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for s.State() != state {
		if time.Now().After(deadline) {
			t.Fatalf("state = %v, want %v", s.State(), state)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestWithCallbacksConfiguresServer(t *testing.T) {
	var messageID uint16
	callbacks := ServerCallbacks{
		OnMessage:          func(_ session.Session, id uint16, _ []byte) { messageID = id },
		OnSessionNew:       func(session.Session) {},
		OnSessionDestroyed: func(session.Session) {},
	}
	srv, err := New([]string{endpoint}, WithCallbacks(callbacks))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(t.Context())
	if srv.callbacks.OnMessage == nil || srv.callbacks.OnSessionNew == nil || srv.callbacks.OnSessionDestroyed == nil {
		t.Fatal("callbacks were not configured")
	}
	srv.callbacks.OnMessage(nil, 7, nil)
	if messageID != 7 {
		t.Fatalf("message callback received %d, want 7", messageID)
	}
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	limits := DefaultLimits()
	limits.Handshakes = 0
	auth := WithAuthenticator("demo", func(context.Context, *pb.SessionAuth) (*AuthResult, error) {
		return &AuthResult{UserID: "alice"}, nil
	})
	for _, tc := range []struct {
		name   string
		listen []string
		opts   []Option
	}{
		{"no endpoints", nil, nil},
		{"unknown driver", []string{endpoint, "unknown://127.0.0.1:0"}, nil},
		{"nil option", []string{endpoint}, []Option{nil}},
		{"duplicate driver", []string{endpoint}, []Option{WithDriver(tcp.New()), WithDriver(tcp.New())}},
		{"duplicate auth", []string{endpoint}, []Option{auth, auth}},
		{"no handshake slots", []string{endpoint}, []Option{WithLimits(limits)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if srv, err := New(tc.listen, tc.opts...); err == nil {
				srv.Shutdown(t.Context())
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}

type failedWrite struct{ protocol.Link }

func (failedWrite) WriteRecord(context.Context, []byte) error { return io.ErrShortWrite }
func (failedWrite) Close() error                              { return nil }

func TestAuthenticationAndReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	h := observe()
	srv, ep := serve(t, h, WithAuthenticator("demo", func(ctx context.Context, req *pb.SessionAuth) (*AuthResult, error) {
		if string(req.Payload) != "ok" || req.ClientVersion != "v1" || req.Metadata["k"] != "v" {
			return nil, errors.New("bad credentials")
		}
		return &AuthResult{UserID: "alice", UserData: "profile", Response: []byte("welcome")}, nil
	}))
	req := &pb.SessionAuth{Method: "demo", Payload: []byte("ok"), ClientVersion: "v1", Metadata: map[string]string{"k": "v"}}
	login := func(closed chan error, auth *pb.SessionAuth) (session.Session, error) {
		opts := []client.Option{client.WithAuth(auth)}
		if closed != nil {
			opts = append(opts, client.WithCallbacks(client.ClientCallbacks{
				OnClose: func(_ session.Session, err error) { closed <- err },
			}))
		}
		c, err := client.New(ep, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			closeCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			if err := c.Close(closeCtx); err != nil {
				t.Error(err)
			}
		})
		return c.Connect(ctx)
	}
	firstClose := make(chan error, 1)
	local, err := login(firstClose, req)
	if err != nil {
		t.Fatal(err)
	}
	old := wait(t, h.opened)
	old.SetUserData("binding")
	if old.ID() == 0 || local.ID() != 0 || old.AuthData() != "profile" || old.GetUserData() != "binding" || string(local.AuthData().([]byte)) != "welcome" {
		t.Fatal("authentication metadata")
	}
	if _, err := login(nil, &pb.SessionAuth{Method: "demo"}); !errors.Is(err, session.AuthDenied) {
		t.Fatal(err)
	}
	raw, _ := proto.Marshal(req)
	if _, err := srv.login(ctx, failedWrite{}, raw); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	manager := srv.Manager()
	if manager.GetSession(old.ID()) != old || manager.GetSessionByUserID("alice") != old || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("failed login affected old session")
	}
	for i := range 2 {
		closed := make(chan error, 1)
		next, err := login(closed, req)
		if err != nil {
			t.Fatal(err)
		}
		var kick *session.KickoutError
		if err := wait(t, firstClose); !errors.As(err, &kick) || kick.Notify.Reason != pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN {
			t.Fatal("missing duplicate login notification", err)
		}
		if wait(t, h.closed) != old || old.State() != session.StateClosed {
			t.Fatal("wrong destroyed session")
		}
		current := wait(t, h.opened)
		if next.ID() != 0 || current.ID() == old.ID() || manager.GetSession(current.ID()) != current || manager.GetSession(old.ID()) != nil || manager.GetSessionByUserID("alice") != current {
			t.Fatal("incorrect session identity after replacement")
		}
		if srv.Stats().Sessions != 1 || srv.Stats().Kicked != uint64(i+1) || srv.Stats().Destroyed != uint64(i+1) {
			t.Fatal("wrong current session", srv.Stats())
		}
		firstClose, old = closed, current
	}
}

func TestShutdownAndHandshakeTimeout(t *testing.T) {
	for _, stopFirst := range []bool{false, true} {
		l := DefaultLimits()
		if !stopFirst {
			l.HandshakeTimeout = 50 * time.Millisecond
		}
		started := make(chan struct{})
		canceled := make(chan struct{})
		release := make(chan struct{})
		h := observe()
		srv, ep := serve(t, h, WithLimits(l), WithAuthenticator("block", func(ctx context.Context, _ *pb.SessionAuth) (*AuthResult, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return &AuthResult{UserID: "late"}, nil
		}))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		c, err := client.New(ep, client.WithAuth(&pb.SessionAuth{Method: "block"}))
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { _, err := c.Connect(ctx); result <- err }()
		wait(t, started)
		// 分别让停机和握手超时先触发。两种情况下，认证器都在停机开始后才返回。
		if !stopFirst {
			wait(t, canceled)
		}
		stopCtx, stopWaiting := context.WithCancel(ctx)
		stopWaiting()
		err = srv.Shutdown(stopCtx)
		close(release)
		if !errors.Is(err, context.Canceled) {
			t.Fatal("shutdown finished with a pending authenticator", err)
		}
		if stopFirst {
			wait(t, canceled)
		}
		if err := wait(t, result); err == nil || srv.Stats().AuthSuccesses != 0 || len(h.opened) != 0 || len(h.closed) != 0 {
			t.Fatal("published after timeout", err)
		}
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if err := srv.Wait(); err != nil {
			t.Fatal(err)
		}
		want := Stats{Accepted: 1, AuthFailures: 1}
		if !stopFirst {
			want.HandshakeTimeouts = 1
		}
		if got := srv.Stats(); got != want {
			t.Fatalf("stopFirst=%v: stats=%+v, want %+v", stopFirst, got, want)
		}
		c.Close(ctx)
		cancel()
	}
}

type recordingDriver struct {
	*tcp.Driver
	listener transport.Listener
	cancel   context.CancelFunc
}

func (d *recordingDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	if d.listener != nil {
		return nil, errors.New("second listen failed")
	}
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.listener = ln
		if d.cancel != nil {
			d.cancel()
		}
	}
	return ln, err
}

func TestCancelDuringLastListen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := &recordingDriver{Driver: tcp.New(), cancel: cancel}
	s, err := New([]string{endpoint}, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(ctx); !errors.Is(err, context.Canceled) || len(s.ListenAddrs()) != 0 {
		t.Fatal("published listeners after cancellation", err, s.ListenAddrs())
	}
}

func TestStartRollback(t *testing.T) {
	d := &recordingDriver{Driver: tcp.New()}
	s, err := New([]string{endpoint, endpoint}, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err == nil || s.Wait() != err {
		t.Fatal("missing startup failure", err)
	}
	l, err := net.Listen("tcp", d.listener.Addr().String())
	if err != nil {
		t.Fatal("first listener leaked", err)
	}
	l.Close()
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestWaitReportsAcceptError(t *testing.T) {
	d := &recordingDriver{Driver: tcp.New()}
	endpoints := []string{endpoint}
	s, err := New(endpoints, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	endpoints[0] = "invalid" // New 已解析并保存端点和覆盖驱动。
	startServer(t, s)
	results := make(chan error, 2)
	for range cap(results) {
		go func() { results <- s.Wait() }()
	}
	if err := d.listener.Close(); err != nil {
		t.Fatal(err)
	}
	for range cap(results) {
		if err := wait(t, results); !errors.Is(err, net.ErrClosed) {
			t.Fatal("missing accept error", err)
		}
	}
}

func TestLoginWithoutResumeToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	limits := DefaultLimits()
	limits.ReconnectTimeout = 0
	h := observe()
	srv, ep := serve(t, h, WithLimits(limits))
	raw, err := tcp.New().Dial(ctx, ep)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	link, hello, err := protocol.ClientHandshake(ctx, raw, transport.SchemeTCP, nil)
	if err != nil || hello.ReconnectTimeoutMs != 0 {
		t.Fatal("expected resume to be disabled", err)
	}
	if hello.HeartbeatIntervalMs != 5000 || hello.HeartbeatTimeoutMs != 15000 {
		t.Fatal("unexpected default heartbeat parameters", hello)
	}
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH, &pb.SessionAuth{}); err != nil {
		t.Fatal(err)
	}
	ack := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil || !ack.Success || len(ack.SessionToken) != 0 {
		t.Fatal("expected success without a token", err)
	}
	remote := wait(t, h.opened)
	if remote.ID() == 0 || srv.Manager().GetSession(remote.ID()) != remote {
		t.Fatal("server session missing without a resume token")
	}
}

func TestTwoResumesOnWire(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h := observe()
	l := DefaultLimits()
	l.HeartbeatInterval = 1500 * time.Millisecond
	l.HeartbeatTimeout = 6 * time.Second
	l.ReconnectTimeout = 500 * time.Millisecond
	srv, ep := serve(t, h, WithLimits(l), WithCompression(true), WithAuthenticator("demo", func(context.Context, *pb.SessionAuth) (*AuthResult, error) {
		return &AuthResult{UserID: "alice", UserData: "profile", Response: []byte("login only")}, nil
	}))
	dial := func() transport.Link {
		t.Helper()
		link, err := tcp.New().Dial(ctx, ep)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { link.Close() })
		p, err := protocol.Read(ctx, link)
		if err != nil || p.Type != pb.PacketType_PACKET_HANDSHAKE || p.MsgID != uint16(pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO) {
			t.Fatal("expected SERVER_HELLO before auth or resume", p, err)
		}
		hello := new(pb.ServerHello)
		want := &pb.ServerHello{
			MaxPlainBytes: uint32(l.MaxPlain), Compression: pb.CompressionType_COMPRESSION_LZ4,
			HeartbeatIntervalMs: 1500, HeartbeatTimeoutMs: 6000, ReconnectTimeoutMs: 500,
		}
		if err := proto.Unmarshal(p.Payload, hello); err != nil || !proto.Equal(hello, want) {
			t.Fatal("incorrect link parameters", hello, err)
		}
		return link
	}
	link := dial()
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH, &pb.SessionAuth{Method: "demo"}); err != nil {
		t.Fatal(err)
	}
	auth := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, auth); err != nil || !auth.Success {
		t.Fatal(err)
	}
	remote := wait(t, h.opened)
	if len(auth.SessionToken) == 0 || auth.Reason != "" || string(auth.UserData) != "login only" {
		t.Fatal("incorrect authentication response")
	}
	resume := func(clientReceived uint32, token []byte, reason string) transport.Link {
		t.Helper()
		conn := dial()
		req := &pb.SessionResume{ClientReceived: clientReceived, SessionToken: token}
		if err := protocol.WriteControl(ctx, conn, pb.SessionMsgId_SESSION_RESUME, req); err != nil {
			t.Fatal(err)
		}
		resp := new(pb.SessionResumeAck)
		if err := protocol.ReadControl(ctx, conn, pb.SessionMsgId_SESSION_RESUME_ACK, resp); err != nil {
			t.Fatal("first frame", err)
		}
		// 恢复时不重复下发登录数据，也不暴露服务端保存的认证结果。
		want := &pb.SessionResumeAck{Success: true, ServerReceived: 1}
		if reason != "" {
			want = &pb.SessionResumeAck{Reason: reason}
		}
		if !proto.Equal(resp, want) {
			t.Fatalf("RESUME_ACK = %v, want %v", resp, want)
		}
		return conn
	}
	resume(0, auth.SessionToken, "RESUME_BUSY").Close()
	resume(0, auth.SessionToken[:len(auth.SessionToken)-1], "RESUME_GONE").Close()
	bad := append([]byte(nil), auth.SessionToken...)
	bad[len(bad)-1] ^= 1
	resume(0, bad, "RESUME_GONE").Close()
	packetCodec := codec.NewPacketCodec(codec.CompressionConfig{})
	app, _ := packetCodec.EncodePacket(codec.NewAppPacket(1, 0, 11, nil))
	if err := link.WriteRecord(ctx, app); err != nil {
		t.Fatal(err)
	}
	ping, _ := packetCodec.EncodePacket(codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, nil))
	if err := link.WriteRecord(ctx, ping); err != nil {
		t.Fatal(err)
	}
	if p, err := protocol.Read(ctx, link); err != nil || p.Type != pb.PacketType_PACKET_HEARTBEAT || p.Ack != 1 {
		t.Fatal(p, err)
	}
	for _, i := range []byte{1, 2} {
		if err := remote.Send(12, []byte{i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(1); i <= 3; i++ {
		p, err := protocol.Read(ctx, link)
		if err != nil || p.Seq != i || p.Ack != 1 || p.MsgID != 12 || len(p.Payload) != 1 || p.Payload[0] != byte(i) {
			t.Fatal(i, p, err)
		}
		link.Close()
		waitState(t, remote, session.StateDisconnected)
		if i == 1 {
			if err := remote.Send(12, []byte{3}); err != nil {
				t.Fatal(err)
			}
			resume(4, auth.SessionToken, "RESUME_HISTORY").Close()
		}
		if i < 3 {
			link = resume(i, auth.SessionToken, "")
		}
	}
	if wait(t, h.closed) != remote || remote.State() != session.StateClosed {
		t.Fatal("wrong session expired")
	}
	if srv.Manager().GetSession(remote.ID()) != nil || srv.Stats().ResumeSuccesses != 2 || len(h.opened) != 0 {
		t.Fatal(srv.Stats())
	}
	if m := wait(t, h.messages); m.id != 11 || len(m.payload) != 0 {
		t.Fatal("unexpected request", m)
	}
	if st := srv.Stats(); st.Sent != 3 || st.Received != 1 || st.Destroyed != 1 {
		t.Fatal("unexpected application counters", st)
	}
	resume(3, auth.SessionToken, "RESUME_GONE").Close()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if st := srv.Stats(); st.Accepted != 8 || st.ResumeFailures != 5 || st.ResumeSuccesses != 2 || st.AuthSuccesses != 1 {
		t.Fatalf("incorrect resume counters: %+v", st)
	}
}

func TestShutdownBeforeStart(t *testing.T) {
	s, err := New([]string{endpoint})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Start() == nil || s.Shutdown(ctx) != nil || s.Wait() != nil {
		t.Fatal("stopped server restarted or rejected repeated shutdown")
	}
}
