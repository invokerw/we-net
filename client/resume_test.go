package client

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	intsession "github.com/invokerw/we-net/internal/session"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

func testConnection(t *testing.T, link protocol.Link, hello *pb.ServerHello, token []byte) *connection {
	t.Helper()
	ack := &pb.SessionAuthAck{Success: true, SessionToken: token, UserData: []byte("login")}
	s, err := intsession.NewClientSession(link, hello, ack)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return &connection{hello: hello, s: s, done: make(chan struct{})}
}

// 服务端不回复心跳，让客户端按 Hello 下发的收包超时关闭连接。
type silentLink struct{ heartbeats int }

func (*silentLink) ReadRecord(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (l *silentLink) WriteRecord(_ context.Context, data []byte) error {
	p, err := codec.DecodeFrame(data)
	if err != nil || p.Type != pb.PacketType_PACKET_HEARTBEAT || p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) {
		return session.ProtocolError
	}
	l.heartbeats++
	return nil
}
func (*silentLink) Close() error { return nil }

func TestHelloTimersWithResumeDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		link := new(silentLink)
		a := testConnection(t, link, &pb.ServerHello{MaxPlainBytes: 4096, HeartbeatIntervalMs: 10, HeartbeatTimeoutMs: 25, ReconnectTimeoutMs: 0}, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var closeErr error
		c := &Client{
			current: a,
			callbacks: ClientCallbacks{
				OnClose: func(_ session.Session, err error) { closeErr = err },
				OnDisconnect: func(session.Session, error) {
					t.Error("unexpected reconnect")
					cancel()
				},
			},
		}
		go c.maintain(ctx, cancel, a)
		time.Sleep(24 * time.Millisecond)
		synctest.Wait()
		if link.heartbeats != 2 || a.s.State() != session.StateConnected {
			t.Fatal("unexpected heartbeat schedule", link.heartbeats, a.s.State())
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if !errors.Is(closeErr, context.DeadlineExceeded) || a.s.State() != session.StateClosed || c.Stats().DialAttempts != 0 {
			t.Fatal("expected timeout without redial", closeErr, a.s.State(), c.Stats())
		}
	})
}

type offlineDriver struct{ *tcp.Driver }

func (offlineDriver) Dial(context.Context, string) (transport.Link, error) {
	return nil, errors.New("offline")
}

func TestReconnectRepeatsLastBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &Client{
			driver:       offlineDriver{tcp.New()},
			statsEnabled: true,
			reconnectPolicy: ReconnectPolicy{
				Backoff:     []time.Duration{time.Second, 2 * time.Second},
				MaxAttempts: 3,
			},
		}
		start := time.Now()
		if err := c.reconnect(t.Context(), &connection{}); !errors.Is(err, session.SessionGone) {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second || c.Stats().ResumeFailures != 3 {
			t.Fatalf("expected delays of 1s, 2s, 2s, got %v with stats %+v", elapsed, c.Stats())
		}
	})
}

type resumeDriver struct {
	*tcp.Driver
	transport.Link
	hello   *pb.ServerHello
	request *pb.SessionResume
	closed  bool
}

func (d *resumeDriver) Dial(context.Context, string) (transport.Link, error) { return d, nil }
func (d *resumeDriver) ReadRecord(context.Context) ([]byte, error) {
	c := codec.NewPacketCodec(codec.CompressionConfig{})
	if d.request != nil {
		payload, err := proto.Marshal(&pb.SessionResumeAck{Success: true})
		if err != nil {
			return nil, err
		}
		return c.EncodePacket(codec.NewSessionPacket(pb.SessionMsgId_SESSION_RESUME_ACK, payload))
	}
	payload, err := proto.Marshal(d.hello)
	if err != nil {
		return nil, err
	}
	return c.EncodePacket(codec.NewHandshakePacket(pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, payload))
}
func (d *resumeDriver) WriteRecord(_ context.Context, data []byte) error {
	d.request = new(pb.SessionResume)
	p, err := codec.DecodeFrame(data)
	if err != nil || p.Type != pb.PacketType_PACKET_SESSION || p.MsgID != uint16(pb.SessionMsgId_SESSION_RESUME) {
		return session.ProtocolError
	}
	return proto.Unmarshal(p.Payload, d.request)
}
func (d *resumeDriver) Close() error { d.closed = true; return nil }

func TestResumeReturnsOpaqueToken(t *testing.T) {
	hello := &pb.ServerHello{MaxPlainBytes: 4096, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000, ReconnectTimeoutMs: 300000}
	for _, token := range [][]byte{{0}, {0xff, 0, 0x80}, make([]byte, 40), bytes.Repeat([]byte{0, 0xfe}, 50)} {
		a := testConnection(t, nil, hello, token)
		if err := a.s.HandlePacket(nil, codec.NewAppPacket(1, 0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		a.s.Disconnect(nil)
		d := &resumeDriver{Driver: tcp.New(), hello: hello}
		c := &Client{driver: d}
		if err := c.resume(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		if a.s.ID() != 0 || d.request == nil || d.request.ClientReceived != 1 || !bytes.Equal(d.request.SessionToken, token) {
			t.Fatalf("incorrect resume request for %d-byte token", len(token))
		}
		if string(a.s.AuthData().([]byte)) != "login" {
			t.Fatal("resume replaced the original authentication data")
		}
	}
}

func TestResumeRejectsChangedHelloBeforeToken(t *testing.T) {
	first := &pb.ServerHello{MaxPlainBytes: 4096, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000, ReconnectTimeoutMs: 300000}
	a := testConnection(t, nil, first, []byte("token"))
	for _, change := range []func(*pb.ServerHello){
		func(h *pb.ServerHello) { h.MaxPlainBytes = 2048 },
		func(h *pb.ServerHello) { h.Compression = pb.CompressionType_COMPRESSION_LZ4 },
		func(h *pb.ServerHello) { h.HeartbeatIntervalMs++ },
		func(h *pb.ServerHello) { h.HeartbeatTimeoutMs++ },
		func(h *pb.ServerHello) { h.ReconnectTimeoutMs = 0 },
	} {
		next := proto.Clone(first).(*pb.ServerHello)
		change(next)
		d := &resumeDriver{Driver: tcp.New(), hello: next}
		c := &Client{driver: d}
		if err := c.resume(t.Context(), a); !errors.Is(err, session.ProtocolError) || d.request != nil || !d.closed {
			t.Fatalf("changed Hello %v: err=%v, sent=%t, closed=%v", next, err, d.request != nil, d.closed)
		}
	}
}

func TestResumeResult(t *testing.T) {
	for _, tc := range []struct {
		name string
		ack  *pb.SessionResumeAck
		want uint32
		err  error
	}{
		{"zero", &pb.SessionResumeAck{Success: true}, 0, nil},
		{"received", &pb.SessionResumeAck{Success: true, ServerReceived: 42}, 42, nil},
		{"missing", &pb.SessionResumeAck{}, 0, session.ProtocolError},
		{"missing success", &pb.SessionResumeAck{ServerReceived: 42}, 0, session.ProtocolError},
		{"success with reason", &pb.SessionResumeAck{Success: true, Reason: "RESUME_BUSY"}, 0, session.ProtocolError},
		{"failure with progress", &pb.SessionResumeAck{Reason: "RESUME_BUSY", ServerReceived: 42}, 0, session.ProtocolError},
		{"busy", &pb.SessionResumeAck{Reason: "RESUME_BUSY"}, 0, session.Busy},
		{"gone", &pb.SessionResumeAck{Reason: "RESUME_GONE"}, 0, session.SessionGone},
		{"history", &pb.SessionResumeAck{Reason: "RESUME_HISTORY"}, 0, session.CursorMismatch},
		{"shutdown", &pb.SessionResumeAck{Reason: "RESUME_SHUTDOWN"}, 0, session.Shutdown},
		{"unknown", &pb.SessionResumeAck{Reason: "unknown"}, 0, session.SessionGone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resumeResult(tc.ack)
			if got != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("resumeResult = (%d, %v), want (%d, %v)", got, err, tc.want, tc.err)
			}
		})
	}
}
