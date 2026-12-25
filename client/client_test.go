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
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
	"go.uber.org/goleak"
)

// 第一次拨号后由测试决定何时放行重连，确保两个方向都在离线期间发送。
type gatedDriver struct {
	*tcp.Driver
	first transport.Link
	retry chan struct{}
	allow chan struct{}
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
		return d.Driver.Dial(ctx, ep)
	}
}

type handler struct {
	session.BuiltinHandler
	opened, lost, resumed chan session.Session
	data                  chan *pb.GameData
	closed                chan error
}

func newHandler() *handler {
	return &handler{
		opened: make(chan session.Session, 2), lost: make(chan session.Session, 2),
		resumed: make(chan session.Session, 2), data: make(chan *pb.GameData, 4), closed: make(chan error, 2),
	}
}
func (h *handler) OnOpen(_ context.Context, s session.Session) { h.opened <- s }
func (h *handler) OnDisconnect(s session.Session, _ error)     { h.lost <- s }
func (h *handler) OnReconnect(s session.Session)               { h.resumed <- s }
func (h *handler) OnClose(_ session.Session, err error)        { h.closed <- err }
func (h *handler) OnGameData(_ context.Context, _ session.Session, m *pb.GameData) error {
	h.data <- m
	return nil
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
	up, down := newHandler(), newHandler()
	srv, err := server.New([]string{"tcp://127.0.0.1:0"}, up, server.WithCompression(true))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(ctx)
	driver := &gatedDriver{Driver: tcp.New(), allow: make(chan struct{}), retry: make(chan struct{}, 1)}
	c, err := client.New("tcp://"+srv.ListenAddrs()[0], down, client.WithDriver(driver))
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
	local, remote := receive(t, down.opened), receive(t, up.opened)
	for _, s := range sessions {
		if s != local {
			t.Fatal("concurrent connect created two sessions")
		}
	}
	local.SetContext("bound")
	driver.first.Close()
	if receive(t, down.lost) != local || receive(t, up.lost) != remote {
		t.Fatal("wrong disconnect")
	}
	receive(t, driver.retry)
	payload := bytes.Repeat([]byte("abc"), 1000)
	if err := local.SendGameData(ctx, &pb.GameData{DataType: 11}); err != nil {
		t.Fatal(err)
	}
	if err := remote.SendGameData(ctx, &pb.GameData{DataType: 12, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	close(driver.allow)
	if receive(t, down.resumed) != local || receive(t, up.resumed) != remote || local.Context() != "bound" {
		t.Fatal("identity lost")
	}
	if m := receive(t, up.data); m.DataType != 11 || len(m.Payload) != 0 {
		t.Fatal(m)
	}
	if m := receive(t, down.data); m.DataType != 12 || !bytes.Equal(m.Payload, payload) {
		t.Fatal("bad compressed response")
	}
	if len(up.opened) != 0 || len(down.opened) != 0 || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("re-authenticated")
	}
	// 原会话被销毁，后续恢复必须明确失败。只有应用再次 Connect 才开始新的历史。
	remote.RequestClose()
	if err := receive(t, down.closed); !errors.Is(err, session.SessionGone) || srv.Stats().AuthSuccesses != 1 {
		t.Fatal("unexpected recovery after session removal", err)
	}
	fresh, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st := fresh.(session.Diagnostics).Stats(); fresh.ID() == local.ID() || st.Received != 0 || st.Enqueued != 0 || st.Generation != 1 {
		t.Fatal("new login reused old progress", st)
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

func TestCloseWaitsForLoginCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &failedLogin{Driver: tcp.New(), release: make(chan struct{})}
		c, err := client.New("tcp://127.0.0.1:0", client.BuiltinHandler{}, client.WithDriver(d))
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
