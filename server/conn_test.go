package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/internal/protocol"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

func TestHandshakeTimeoutBeforeSessionRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	limits := DefaultLimits()
	limits.HandshakeTimeout = 100 * time.Millisecond
	srv, ep := serve(t, observe(), WithLimits(limits))
	link, err := tcp.New().Dial(ctx, ep)
	if err != nil {
		t.Fatal(err)
	}
	defer link.Close()
	if _, _, err := protocol.ClientHandshake(ctx, link, transport.SchemeTCP, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := link.ReadRecord(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("server did not close idle handshake", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := srv.Stats(); got != (Stats{Accepted: 1, HandshakeTimeouts: 1}) {
		t.Fatalf("idle handshake counted as a session request: %+v", got)
	}
}

// 第一条连接收到 Hello 后先不认证，确保唯一的名额仍在使用。
func TestHandshakeLimitAndRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	limits := DefaultLimits()
	limits.Handshakes = 1
	h := observe()
	srv, ep := serve(t, h, WithLimits(limits))
	dial := func() transport.Link {
		t.Helper()
		link, err := tcp.New().Dial(ctx, ep)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { link.Close() })
		return link
	}
	first, _, err := protocol.ClientHandshake(ctx, dial(), transport.SchemeTCP, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dial().ReadRecord(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("expected immediate rejection without Hello", err)
	}
	if got := srv.Stats(); got != (Stats{Accepted: 2, Rejected: 1}) {
		t.Fatalf("rejection counted as a handshake: %+v", got)
	}
	if err := protocol.WriteControl(ctx, first, pb.SessionMsgId_SESSION_AUTH, &pb.SessionAuth{Method: "unknown"}); err != nil {
		t.Fatal(err)
	}
	ack := new(pb.SessionAuthAck)
	if err := protocol.ReadControl(ctx, first, pb.SessionMsgId_SESSION_AUTH_ACK, ack); err != nil || ack.Success {
		t.Fatal("expected auth denial", ack, err)
	}
	// 等服务端释放失败握手的名额并关闭连接，再发起下一次登录。
	if _, err := first.ReadRecord(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("expected connection close", err)
	}
	c, err := client.New(ep)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, h.opened)
	want := Stats{Accepted: 3, Rejected: 1, AuthFailures: 1, AuthSuccesses: 1, Sessions: 1, Connected: 1}
	if got := srv.Stats(); got != want {
		t.Fatalf("stats=%+v, want %+v", got, want)
	}
}

// Alice 的回调阻塞时 Bob 应能登录并收发。Alice 自己的 APP 必须等回调完成。
func TestCallbacksReleaseHandshakeSlot(t *testing.T) {
	for _, event := range []string{"new", "resume", "replacement"} {
		t.Run(event, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			limits := DefaultLimits()
			limits.Handshakes = 1
			srv, err := New([]string{endpoint}, WithLimits(limits), WithAuthenticator("demo", func(_ context.Context, req *pb.SessionAuth) (*AuthResult, error) {
				user := string(req.Payload)
				return &AuthResult{UserID: user, UserData: user}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			block := sync.OnceFunc(func() { close(entered); <-release })
			h := observe()
			srv.OnSessionNew(func(s session.Session) {
				if event == "new" && s.AuthData() == "alice" {
					block()
				}
				h.opened <- s
			})
			srv.OnSessionDestroyed(func(s session.Session) {
				if event == "replacement" && s.AuthData() == "alice" {
					block()
				}
			})
			srv.OnGameData(func(_ session.Session, msg *pb.GameData) { h.data <- msg })
			ep := startServer(t, srv)
			login := func(user string) session.Session {
				t.Helper()
				c, err := client.New(ep, client.WithAuth(&pb.SessionAuth{Method: "demo", Payload: []byte(user)}))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { c.Close(context.Background()) })
				s, err := c.Connect(ctx)
				if err != nil {
					t.Fatal(user, err)
				}
				return s
			}

			alice := login("alice")
			switch event {
			case "resume":
				remote := srv.Manager().GetSessionImpl(wait(t, h.opened).ID())
				remote.OnResume(block)
				remote.Disconnect(remote.Conn())
			case "replacement":
				wait(t, h.opened)
				alice = login("alice")
			}
			wait(t, entered)
			if err := alice.Send(&pb.GameData{DataType: 1}); err != nil {
				t.Fatal(err)
			}
			bob := login("bob")
			if wait(t, h.opened).AuthData() != "bob" {
				t.Fatal("new session notified before old session destruction finished")
			}
			if err := bob.Send(&pb.GameData{DataType: 2}); err != nil {
				t.Fatal(err)
			}
			if wait(t, h.data).DataType != 2 {
				t.Fatal("received Alice's message before her callback returned")
			}
			unblock()
			if event != "resume" && wait(t, h.opened).AuthData() != "alice" {
				t.Fatal("missing new session notification")
			}
			if wait(t, h.data).DataType != 1 || len(h.opened) != 0 || srv.Stats().Rejected != 0 {
				t.Fatal("incorrect delivery after unblocking", srv.Stats())
			}
		})
	}
}
