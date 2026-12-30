package tcp_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/invokerw/we-net/client"
	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/server"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/internal/stream"
	"github.com/invokerw/we-net/transport/tcp"
)

type truncateDriver struct {
	*tcp.Driver
	listening chan string
	dials     atomic.Int32
	written   chan int
}

func (d *truncateDriver) Listen(ctx context.Context, ep string) (transport.Listener, error) {
	ln, err := d.Driver.Listen(ctx, ep)
	if err == nil {
		d.listening <- "tcp://" + ln.Addr().String()
	}
	return ln, err
}
func (d *truncateDriver) Dial(ctx context.Context, ep string) (transport.Link, error) {
	if d.dials.Add(1) != 1 {
		return d.Driver.Dial(ctx, ep)
	}
	u, err := transport.ParseEndpoint(ep)
	if err != nil {
		return nil, err
	}
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, err
	}
	return stream.NewLink(&truncateConn{conn, d.written}, transport.SchemeTCP), nil
}

type truncateConn struct {
	net.Conn
	written chan int
}

const truncatedRecordSize = codec.HeaderSize + 16 + 73 // APP 帧头、GCM 标签、测试载荷

func (c *truncateConn) Write(p []byte) (int, error) {
	if len(p) == truncatedRecordSize+2 && int(binary.BigEndian.Uint16(p)) == truncatedRecordSize {
		n, err := c.Conn.Write(p[:len(p)/2])
		c.written <- n
		c.Conn.Close()
		if err == nil {
			err = net.ErrClosed
		}
		return n, err
	}
	return c.Conn.Write(p)
}

func TestResumePartialTCPWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	d := &truncateDriver{Driver: tcp.New(), listening: make(chan string, 1), written: make(chan int, 1)}
	opened := make(chan session.Session, 1)
	messages := make(chan []byte, 2)
	limits := server.DefaultLimits()
	// 整个测试期间没有心跳，补发完成必须独立于对端的下一次 ACK。
	limits.HeartbeatInterval, limits.HeartbeatTimeout = 10*time.Second, 30*time.Second
	s, err := server.New([]string{"tcp://127.0.0.1:0"},
		server.WithServerKey(key), server.WithDriver(d), server.WithLimits(limits),
		server.WithCallbacks(server.ServerCallbacks{
			OnSessionNew: func(sess session.Session) { opened <- sess },
			OnMessage: func(_ session.Session, id uint16, payload []byte) {
				if id != 11 {
					t.Errorf("unexpected message ID %d", id)
				}
				messages <- payload
			},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(context.Background()) }()
	defer func() {
		if err := s.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
	}()
	var ep string
	select {
	case ep = <-d.listening:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c, err := client.New(ep, client.WithServerPublicKey(key.Public().(ed25519.PublicKey)), client.WithDriver(d))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	local, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var remote session.Session
	select {
	case remote = <-opened:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	payload := bytes.Repeat([]byte{7}, 73)
	if err := local.Send(11, payload); err != nil {
		t.Fatal(err)
	}
	var n int
	select {
	case n = <-d.written:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case m := <-messages:
		if !bytes.Equal(m, payload) {
			t.Fatal(m)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for c.Stats().ResumeSuccesses == 0 || s.Stats().ResumeSuccesses == 0 {
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	const writeSize = truncatedRecordSize + 2 // TCP 长度前缀
	if n != writeSize/2 || c.Stats().ResumeSuccesses != 1 || s.Stats().ResumeSuccesses != 1 || s.Stats().Received != 1 {
		t.Fatal(n, c.Stats(), s.Stats())
	}
	if local.ID() != 0 || remote.ID() == 0 || s.Manager().GetSession(remote.ID()) != remote {
		t.Fatal("incorrect session identity after resume")
	}
	// 随后的消息必须沿着同一序列继续，不能重复补发或跳号。
	if err := local.Send(11, []byte("next")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-messages:
		if string(m) != "next" || s.Stats().Received != 2 {
			t.Fatal("unexpected replay", m, s.Stats())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
