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

func serve(t *testing.T, h session.EventHandler, opts ...Option) (*Server, string) {
	t.Helper()
	srv, err := New([]string{endpoint}, h, opts...)
	if err != nil {
		t.Fatal(err)
	}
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
	return srv, "tcp://" + srv.ListenAddrs()[0]
}
func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(2 * time.Second):
		t.Fatal("event timed out")
		var zero T
		return zero
	}
}

type observer struct {
	BuiltinHandler
	opened chan session.Session
	lost   chan session.Session
	closed chan error
	block  chan struct{}
}

func observe() *observer {
	return &observer{opened: make(chan session.Session, 4), lost: make(chan session.Session, 4), closed: make(chan error, 4)}
}
func (o *observer) OnOpen(_ context.Context, s session.Session) {
	o.opened <- s
	if o.block != nil {
		<-o.block
	}
}
func (o *observer) OnDisconnect(s session.Session, _ error) { o.lost <- s }
func (o *observer) OnClose(_ session.Session, err error)    { o.closed <- err }

type failedWrite struct{ protocol.Link }

func (failedWrite) WriteRecord(context.Context, []byte) error { return io.ErrShortWrite }

func TestAuthenticationAndReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	h := observe()
	h.block = make(chan struct{})
	srv, ep := serve(t, h, WithAuthenticator("demo", func(ctx context.Context, req *pb.SessionAuth) (*AuthResult, error) {
		if string(req.Payload) != "ok" || req.ClientVersion != "v1" || req.Metadata["k"] != "v" {
			return nil, errors.New("bad credentials")
		}
		return &AuthResult{UserID: "alice", UserData: "profile", Response: []byte("welcome")}, nil
	}))
	defer func() {
		select {
		case <-h.block:
		default:
			close(h.block)
		}
	}()
	req := &pb.SessionAuth{Method: "demo", Payload: []byte("ok"), ClientVersion: "v1", Metadata: map[string]string{"k": "v"}}
	login := func(handler *observer, auth *pb.SessionAuth) (session.Session, error) {
		c, err := client.New(ep, handler, client.WithAuth(auth))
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
	oldClient := observe()
	local, err := login(oldClient, req)
	if err != nil {
		t.Fatal(err)
	}
	old := wait(t, h.opened)
	if old.ID() != local.ID() || old.Context() != "profile" || string(local.Context().([]byte)) != "welcome" {
		t.Fatal("authentication metadata")
	}
	if _, err := login(observe(), &pb.SessionAuth{Method: "demo"}); !errors.Is(err, session.AuthDenied) {
		t.Fatal(err)
	}
	raw, _ := proto.Marshal(req)
	if err := srv.login(ctx, failedWrite{}, raw); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	if srv.GetSession(old.ID()) != old || srv.GetSessionByUserID("alice") != old || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("failed login affected old session")
	}
	middleClient := observe()
	middle, err := login(middleClient, req)
	if err != nil {
		t.Fatal(err)
	}
	var kick *session.KickoutError
	if err := wait(t, oldClient.closed); !errors.As(err, &kick) || kick.Notify.Reason != pb.KickoutReason_KICKOUT_DUPLICATE_LOGIN {
		t.Fatal("missing duplicate login notification", err)
	}
	// 第一次 OnOpen 尚未返回，第二个登录又被第三个替换。
	next, err := login(observe(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := wait(t, middleClient.closed); !errors.As(err, &kick) || srv.GetSession(middle.ID()) != nil {
		t.Fatal("middle session was not replaced", err)
	}
	if len(h.opened) != 0 || len(h.closed) != 0 {
		t.Fatal("callbacks overtook previous OnOpen")
	}
	close(h.block)
	wait(t, h.closed)
	current := wait(t, h.opened)
	if current.ID() != next.ID() || srv.GetSession(old.ID()) != nil || srv.GetSessionByUserID("alice") != current || srv.Stats().Sessions != 1 || len(h.closed) != 0 {
		t.Fatal("wrong current session")
	}
}

func TestShutdownAndHandshakeTimeout(t *testing.T) {
	for _, stop := range []bool{false, true} {
		l := DefaultLimits()
		if !stop {
			l.HandshakeTimeout = 50 * time.Millisecond
		}
		started := make(chan struct{})
		finished := make(chan struct{})
		h := observe()
		srv, ep := serve(t, h, WithLimits(l), WithAuthenticator("block", func(ctx context.Context, _ *pb.SessionAuth) (*AuthResult, error) {
			close(started)
			<-ctx.Done()
			close(finished)
			return &AuthResult{UserID: "late"}, nil
		}))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		c, err := client.New(ep, client.BuiltinHandler{}, client.WithAuth(&pb.SessionAuth{Method: "block"}))
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { _, err := c.Connect(ctx); result <- err }()
		wait(t, started)
		if stop {
			if err := srv.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
		}
		wait(t, finished)
		if err := wait(t, result); err == nil || srv.Stats().AuthSuccesses != 0 || len(h.opened) != 0 || len(h.closed) != 0 {
			t.Fatal("published after timeout", err)
		}
		c.Close(ctx)
		cancel()
	}
}

type recordingDriver struct {
	*tcp.Driver
	addr   string
	cancel context.CancelFunc
}

func (d *recordingDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	if d.addr != "" {
		return nil, errors.New("second listen failed")
	}
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.addr = ln.Addr().String()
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
	s, err := New([]string{endpoint}, BuiltinHandler{}, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(ctx); !errors.Is(err, context.Canceled) || len(s.ListenAddrs()) != 0 {
		t.Fatal("published listeners after cancellation", err, s.ListenAddrs())
	}
}

func TestStartRollback(t *testing.T) {
	d := &recordingDriver{Driver: tcp.New()}
	s, err := New([]string{endpoint, endpoint}, BuiltinHandler{}, WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err == nil {
		t.Fatal("second listener succeeded")
	}
	l, err := net.Listen("tcp", d.addr)
	if err != nil {
		t.Fatal("first listener leaked", err)
	}
	l.Close()
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestTwoResumesOnWire(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h := observe()
	l := DefaultLimits()
	l.GracePeriod = 500 * time.Millisecond
	srv, ep := serve(t, h, WithLimits(l))
	dial := func() transport.Link {
		link, err := tcp.New().Dial(ctx, ep)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { link.Close() })
		return link
	}
	link := dial()
	if err := protocol.WriteControl(ctx, link, pb.SessionMsgId_SESSION_AUTH, &pb.SessionAuth{}); err != nil {
		t.Fatal(err)
	}
	auth := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, link, pb.SessionMsgId_SESSION_AUTH_ACK, auth); err != nil || !auth.Success {
		t.Fatal(err)
	}
	remote := wait(t, h.opened)
	resume := func(ack uint32, token []byte, reject pb.ResumeReject) transport.Link {
		conn := dial()
		if err := protocol.WriteControl(ctx, conn, pb.SessionMsgId_SESSION_RESUME, &pb.SessionResume{LastAck: ack, SessionToken: token}); err != nil {
			t.Fatal(err)
		}
		resp := new(pb.SessionResumeAck)
		if err := protocol.ReadControl(ctx, conn, pb.SessionMsgId_SESSION_RESUME_ACK, resp); err != nil {
			t.Fatal("first frame", err)
		}
		if resp.Reject != reject || resp.Success != (reject == 0) || resp.Success && resp.ServerAck != 1 {
			t.Fatal(resp)
		}
		return conn
	}
	resume(0, auth.SessionToken, pb.ResumeReject_RESUME_BUSY).Close()
	bad := append([]byte(nil), auth.SessionToken...)
	bad[8] ^= 1
	resume(0, bad, pb.ResumeReject_RESUME_GONE).Close()
	packetCodec := codec.NewPacketCodec(codec.CompressionConfig{})
	app, _ := packetCodec.EncodePacket(codec.NewAppPacket(1, 0, 0, []byte{8, 11}))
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
		if err := remote.Send(ctx, []byte{i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(1); i <= 3; i++ {
		p, err := protocol.Read(ctx, link)
		if err != nil || p.Seq != i || p.Ack != 1 {
			t.Fatal(i, p, err)
		}
		link.Close()
		if wait(t, h.lost) != remote {
			t.Fatal("replaced session")
		}
		if i == 1 {
			if err := remote.Send(ctx, []byte{3}); err != nil {
				t.Fatal(err)
			}
			resume(3, auth.SessionToken, pb.ResumeReject_RESUME_HISTORY).Close()
		}
		if i < 3 {
			link = resume(i, auth.SessionToken, 0)
		}
	}
	if err := wait(t, h.closed); !errors.Is(err, session.SessionGone) {
		t.Fatal(err)
	}
	if err := remote.WaitClosed(ctx); err != nil || srv.GetSession(remote.ID()) != nil || srv.Stats().ResumeSuccesses != 2 || len(h.opened) != 0 {
		t.Fatal(err, srv.Stats())
	}
	resume(3, auth.SessionToken, pb.ResumeReject_RESUME_GONE).Close()
}
