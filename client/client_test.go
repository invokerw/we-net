package client_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"
)

// 第一次拨号后由测试决定何时放行重连，确保两个方向都在离线期间发送。
type gatedDriver struct {
	*tcp.Driver
	first transport.Link
	retry chan struct{}
	allow chan struct{}
}

// 用含切片的值类型模拟不能直接用 == 比较的第三方 Link。
type valueLink struct {
	transport.Link
	_ []byte
}

func (d *gatedDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	if d.first == nil {
		link, err := d.Driver.Dial(ctx, ep)
		d.first = link
		return link, err
	}
	select {
	case d.retry <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.allow:
		link, err := d.Driver.Dial(ctx, ep)
		if err != nil {
			return nil, err
		}
		return valueLink{Link: link}, nil
	}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("missing event")
		var zero T
		return zero
	}
}

func TestAutomaticResume(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opened := make(chan session.Session, 2)
	lost := make(chan session.Session, 2)
	upResumed, downResumed := make(chan session.Session, 2), make(chan session.Session, 2)
	type message struct {
		id      uint16
		payload []byte
	}
	up, down := make(chan message, 2), make(chan message, 2)
	closed := make(chan error, 2)
	srv, err := server.New([]string{"tcp://127.0.0.1:0"},
		server.WithCompression(true),
		server.WithCallbacks(server.ServerCallbacks{
			OnSessionNew: func(s session.Session) {
				s.OnResume(func() { upResumed <- s })
				opened <- s
			},
			OnMessage: func(_ session.Session, id uint16, payload []byte) { up <- message{id, payload} },
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(ctx)
	driver := &gatedDriver{Driver: tcp.New(), allow: make(chan struct{}), retry: make(chan struct{}, 1)}
	c, err := client.New("tcp://"+srv.ListenAddrs()[0],
		client.WithDriver(driver),
		client.WithCallbacks(client.ClientCallbacks{
			OnDisconnect: func(s session.Session, _ error) { lost <- s },
			OnClose:      func(_ session.Session, err error) { closed <- err },
			OnMessage:    func(_ session.Session, id uint16, payload []byte) { down <- message{id, payload} },
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	var wg sync.WaitGroup
	var sessions [6]session.Session
	for i := range sessions {
		wg.Go(func() {
			s, err := c.Connect(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			sessions[i] = s
		})
	}
	wg.Wait()
	local, remote := sessions[0], receive(t, opened)
	local.OnResume(func() { downResumed <- local })
	for _, s := range sessions {
		if s != local {
			t.Fatal("concurrent connect created two sessions")
		}
	}
	local.SetUserData("bound")
	driver.first.Close()
	if receive(t, lost) != local {
		t.Fatal("wrong disconnect")
	}
	receive(t, driver.retry)
	for remote.State() != session.StateDisconnected {
		select {
		case <-ctx.Done():
			t.Fatal("server did not disconnect")
		case <-time.After(time.Millisecond):
		}
	}
	payload := bytes.Repeat([]byte("abc"), 1000)
	if err := local.Send(11, nil); err != nil {
		t.Fatal(err)
	}
	if err := remote.Send(12, payload); err != nil {
		t.Fatal(err)
	}
	close(driver.allow)
	if receive(t, downResumed) != local || receive(t, upResumed) != remote || local.GetUserData() != "bound" {
		t.Fatal("identity lost")
	}
	if m := receive(t, up); m.id != 11 || len(m.payload) != 0 {
		t.Fatal(m)
	}
	if m := receive(t, down); m.id != 12 || !bytes.Equal(m.payload, payload) {
		t.Fatal("bad compressed response")
	}
	if len(opened) != 0 || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("re-authenticated")
	}
	// 原会话被销毁，后续恢复必须明确失败。只有应用再次 Connect 才开始新的历史。
	remote.Close()
	if err := receive(t, closed); !errors.Is(err, session.SessionGone) || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("unexpected recovery after session removal", err)
	}
	fresh, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fresh == local || fresh.ID() != 0 || fresh.GetUserData() != nil || fresh.State() != session.StateConnected {
		t.Fatal("new login reused old state")
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Connect(ctx); !errors.Is(err, session.ErrClosed) {
		t.Fatal(err)
	}
}

type failedLogin struct {
	*tcp.Driver
	transport.Link
	release chan struct{}
}

func (d *failedLogin) Dial(context.Context, string) (transport.Link, error) { return d, nil }
func (*failedLogin) WriteRecord(context.Context, []byte) error              { return io.ErrClosedPipe }
func (d *failedLogin) Close() error                                         { <-d.release; return nil }

// 先完成链路握手，让写 AUTH 失败，验证 Close 等待登录失败后的资源释放。
func (*failedLogin) ReadRecord(context.Context) ([]byte, error) {
	payload, err := proto.Marshal(&pb.ServerHello{MaxPlainBytes: 4096, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000})
	if err != nil {
		return nil, err
	}
	packet := codec.NewHandshakePacket(pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, payload)
	return codec.NewPacketCodec(codec.CompressionConfig{}).EncodePacket(packet)
}

func TestCloseWaitsForLoginCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &failedLogin{Driver: tcp.New(), release: make(chan struct{})}
		c, err := client.New("tcp://127.0.0.1:0", client.WithDriver(d))
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			if _, err := c.Connect(t.Context()); !errors.Is(err, io.ErrClosedPipe) {
				t.Error(err)
			}
		}()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Error("Close returned before failed link was released", err)
		}
		close(d.release)
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
