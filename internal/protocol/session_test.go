package protocol

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

// 无缓冲链路。若两端都先同步写完历史才开始读，第一次 Write 就会卡住。
type pipe struct{ in, out chan []byte }

func (p pipe) ReadRecord(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case data := <-p.in:
		return data, nil
	}
}
func (p pipe) WriteRecord(ctx context.Context, data []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.out <- bytes.Clone(data):
		return nil
	}
}
func (pipe) Close() error { return nil }

func config() Config {
	return Config{Handler: session.BuiltinHandler{}, Limits: session.DefaultLimits(), MaxPlain: 8192, Heartbeat: time.Second, Timeout: 5 * time.Second, Grace: 5 * time.Second}
}
func start(t *testing.T, cfg Config, link Link) (*Session, *binding) {
	t.Helper()
	s := New(cfg)
	s.Start(link, nil, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return s, s.active
}
func read(t *testing.T, frames <-chan []byte) *codec.Packet {
	t.Helper()
	select {
	case data := <-frames:
		p, err := controlCodec.DecodePacket(data)
		if err != nil {
			t.Fatal(err)
		}
		return p
	case <-time.After(time.Second):
		t.Fatal("missing frame")
		return nil
	}
}

func TestResumeAndStaleIO(t *testing.T) {
	ctx := t.Context()
	first := pipe{out: make(chan []byte)}
	s, old := start(t, config(), first)
	msg := []byte{1}
	if err := s.Send(ctx, msg); err != nil {
		t.Fatal(err)
	}
	msg[0] = 42
	p := read(t, first.out)
	if !bytes.Equal(p.Payload, []byte{18, 1, 1}) {
		t.Fatal("mutable history", p)
	}
	if err := s.Send(ctx, []byte{2}); err != nil {
		t.Fatal(err)
	}
	read(t, first.out)
	s.failed(old, io.EOF)
	if err := s.Send(ctx, []byte{3}); err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(ctx, pipe{}, 3, nil); !errors.Is(err, session.CursorMismatch) {
		t.Fatal("ack of offline push", err)
	}
	if err := s.Resume(ctx, pipe{}, 1, func(uint32) error { return io.ErrShortWrite }); !errors.Is(err, io.ErrShortWrite) || s.State() != session.StateDetached || s.Stats().Acked != 0 {
		t.Fatal(err, s.Stats())
	}
	next := pipe{out: make(chan []byte, 8)}
	err := s.Resume(ctx, next, 1, func(ack uint32) error {
		if ack != 0 || s.State() != session.StateResuming {
			t.Fatal(ack, s.State())
		}
		if err := s.Resume(ctx, pipe{}, 1, nil); !errors.Is(err, session.Busy) {
			t.Fatal("second candidate", err)
		}
		if err := s.Send(ctx, []byte{4}); err != nil {
			t.Fatal(err)
		}
		return WriteControl(ctx, next, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{Success: true, ServerAck: ack})
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := read(t, next.out); p.Type != pb.PacketType_PACKET_SESSION || p.MsgID != uint16(pb.SessionMsgId_SESSION_RESUME_ACK) {
		t.Fatal("not RESUME_ACK", p)
	}
	s.failed(old, io.EOF)
	s.failed(old, session.ProtocolError)
	s.receive(old, codec.NewAppPacket(1, 2, 0, nil))
	s.receive(old, codec.NewAppPacket(1, 0, 0, []byte{0xff}))
	for i := uint32(2); i <= 4; i++ {
		p := read(t, next.out)
		if p.Seq != i || p.Ack != 0 || !bytes.Equal(p.Payload, []byte{18, 1, byte(i)}) {
			t.Fatal(p)
		}
	}
	if st := s.Stats(); st.State != session.StateActive || st.Received != 0 || st.Acked != 1 || st.Generation != 2 {
		t.Fatal(st)
	}
}

func TestCloseDuringResume(t *testing.T) {
	s, b := start(t, config(), pipe{})
	s.failed(b, io.EOF)
	err := s.Resume(t.Context(), pipe{}, 0, func(uint32) error { s.RequestClose(); return nil })
	if !errors.Is(err, session.SessionGone) || s.State() != session.StateClosed {
		t.Fatal(err, s.State())
	}
	if err := s.Send(t.Context(), nil); !errors.Is(err, session.ErrClosed) {
		t.Fatal(err)
	}
}

func TestWaitClosedIncludesResumeReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := start(t, config(), pipe{})
		s.failed(b, io.EOF)
		release := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- s.Resume(t.Context(), pipe{}, 0, func(uint32) error {
				<-release
				return io.ErrClosedPipe
			})
		}()
		synctest.Wait()
		s.RequestClose()
		synctest.Wait()
		select {
		case <-s.Done():
			t.Error("session closed while candidate was still writing RESUME_ACK")
		default:
		}
		close(release)
		if err := <-result; !errors.Is(err, session.SessionGone) {
			t.Fatal(err)
		}
	})
}

// 模拟旧连接已经取走了 APP，直到新连接重放成功后才返回写结果。
type delayedWrite struct {
	pipe
	release chan struct{}
}

func (d delayedWrite) WriteRecord(context.Context, []byte) error {
	<-d.release
	return nil
}

func TestLateWriteAfterReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Grace = time.Second
		old := delayedWrite{release: make(chan struct{})}
		s, b := start(t, cfg, old)
		if err := s.Send(t.Context(), []byte("first")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		s.failed(b, io.EOF)
		next := pipe{out: make(chan []byte, 4)}
		err := s.Resume(t.Context(), next, 0, nil)
		synctest.Wait()
		close(old.release)
		if err != nil || read(t, next.out).Seq != 1 {
			t.Fatal("bad replay", err)
		}
		time.Sleep(2 * cfg.Grace)
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if st := s.Stats(); st.Sent != 2 || st.Retransmits != 1 || read(t, next.out).Seq != 2 || len(next.out) != 0 {
			t.Fatal("old writer changed the new cursor", st)
		}
	})
}

type blocked struct{ session.BuiltinHandler }

func (blocked) OnOpen(ctx context.Context, _ session.Session) { <-ctx.Done() }

func TestResumeBusyBeforeSuccessReply(t *testing.T) {
	cfg := config()
	cfg.Handler = blocked{}
	cfg.Limits.ReceiveMessages = 1
	s, b := start(t, cfg, pipe{})
	s.failed(b, io.EOF) // OnDisconnect 占满回调队列。
	err := s.Resume(t.Context(), pipe{}, 0, func(uint32) error {
		t.Error("promised recovery without room for OnReconnect")
		return nil
	})
	if !errors.Is(err, session.Busy) || s.State() != session.StateDetached {
		t.Fatal(err, s.State())
	}
}

func TestReceiveCommitsOnlyAfterDelivery(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    *codec.Packet
		want error
	}{
		{"queue full", codec.NewAppPacket(2, 0, 0, nil), session.ReceiveQueueFull},
		{"bad protobuf", codec.NewAppPacket(2, 0, 0, []byte{0xff}), session.ProtocolError},
		{"duplicate", codec.NewAppPacket(1, 0, 0, nil), session.ProtocolError},
		{"gap", codec.NewAppPacket(3, 0, 0, nil), session.ProtocolError},
		{"future ack", codec.NewAckPacket(1), session.ProtocolError},
		{"wrong heartbeat", codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, 0, nil), session.ProtocolError},
		{"second auth", codec.NewSessionPacket(pb.SessionMsgId_SESSION_AUTH, nil), session.ProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config()
			cfg.Handler = blocked{}
			cfg.Limits.ReceiveMessages = 1
			s, b := start(t, cfg, pipe{})
			if !s.receive(b, codec.NewAppPacket(1, 0, 0, nil)) || s.receive(b, tc.p) || s.Received() != 1 || !errors.Is(s.cause, tc.want) {
				t.Fatal(s.Stats(), s.cause)
			}
		})
	}
}

func TestSendRejectAndHeartbeat(t *testing.T) {
	cfg := config()
	cfg.Limits.SendBytes = 4
	cfg.Limits.SendMessages = 2
	cfg.MaxPlain = 5
	conn := pipe{out: make(chan []byte, 4)}
	s, b := start(t, cfg, conn)
	ctx := t.Context()
	if err := s.Send(ctx, []byte("long")); !errors.Is(err, session.ErrTooLarge) {
		t.Fatal(err)
	}
	if err := s.Send(ctx, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, []byte("x")); !errors.Is(err, session.ErrWouldBlock) {
		t.Fatal(err)
	}
	if err := s.Send(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, nil); !errors.Is(err, session.ErrWouldBlock) {
		t.Fatal(err)
	}
	if read(t, conn.out).Seq != 1 || read(t, conn.out).Seq != 2 {
		t.Fatal("send allocated a gap")
	}
	req, _ := proto.Marshal(&pb.HeartbeatReq{Timestamp: 100})
	s.receive(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 2, req))
	p := read(t, conn.out)
	resp := new(pb.HeartbeatResp)
	if p.Type != pb.PacketType_PACKET_HEARTBEAT || p.Seq != 0 || proto.Unmarshal(p.Payload, resp) != nil || resp.ClientTimestamp != 100 || resp.ServerTimestamp == 0 {
		t.Fatal(p)
	}
	if st := s.Stats(); st.SendBufBytes != 0 || st.Acked != 2 || st.Enqueued != 2 {
		t.Fatal(st)
	}
}

func TestOneWayTrafficBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 2
		conn := pipe{out: make(chan []byte, 4)}
		s, b := start(t, cfg, conn)
		for i := uint32(1); i <= 2; i++ {
			if err := s.Send(t.Context(), []byte{1}); err != nil || read(t, conn.out).Seq != i {
				t.Fatal("missing push", i, err)
			}
			time.Sleep(time.Second)
		}
		if err := s.Send(t.Context(), nil); !errors.Is(err, session.ErrWouldBlock) || s.Stats().OldestUnacked != 2*time.Second {
			t.Fatal("writes released unacknowledged messages", err, s.Stats())
		}
		s.receive(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 1, nil))
		if read(t, conn.out).Type != pb.PacketType_PACKET_HEARTBEAT || s.Stats().OldestUnacked != time.Second {
			t.Fatal("heartbeat failed to release the confirmed prefix", s.Stats())
		}
		if err := s.Send(t.Context(), nil); err != nil || read(t, conn.out).Seq != 3 {
			t.Fatal("failed to reuse window capacity", err)
		}
	})
}

func TestDuplexReplay(t *testing.T) {
	up, down := make(chan []byte), make(chan []byte)
	var ends []*Session
	for i := range 2 {
		cfg := config()
		cfg.Client = i == 0
		old := pipe{out: make(chan []byte, 16)}
		s, b := start(t, cfg, old)
		for j := range 16 {
			if err := s.Send(t.Context(), bytes.Repeat([]byte{byte(j)}, 4096)); err != nil {
				t.Fatal(err)
			}
			read(t, old.out)
		}
		s.failed(b, io.EOF)
		ends = append(ends, s)
	}
	for i, conn := range []pipe{{down, up}, {up, down}} {
		if err := ends[i].Resume(t.Context(), conn, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range ends {
		deadline := time.After(2 * time.Second)
		for s.Stats().Acked != 16 || s.Stats().Retransmits != 16 || s.Stats().Received != 16 {
			select {
			case <-time.After(time.Millisecond):
			case <-deadline:
				t.Fatal("duplex replay stalled", s.Stats())
			}
		}
	}
}

func TestKickoutEndsSession(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		conn := pipe{}
		if !blocked {
			conn.out = make(chan []byte, 1)
		}
		s, _ := start(t, config(), conn)
		done := make(chan error, 1)
		go func() { done <- s.Kickout(&pb.KickoutNotify{Message: "end"}) }()
		select {
		case err := <-done:
			if blocked {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				p := read(t, conn.out)
				notice := new(pb.KickoutNotify)
				if p.MsgID != uint16(pb.SessionMsgId_SESSION_KICKOUT) || proto.Unmarshal(p.Payload, notice) != nil || notice.Message != "end" {
					t.Fatal(p)
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatal("unbounded kickout")
		}
		if s.State() != session.StateClosed {
			t.Fatal(s.Stats())
		}
	}
}

func TestHeartbeatTimeoutAndRepeatedDisconnect(t *testing.T) {
	cfg := config()
	cfg.Client = true
	cfg.Heartbeat = 10 * time.Millisecond
	cfg.Timeout = 100 * time.Millisecond
	conn := pipe{out: make(chan []byte, 32)}
	s, b := start(t, cfg, conn)
	p := read(t, conn.out)
	if p.Type != pb.PacketType_PACKET_HEARTBEAT || p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) {
		t.Fatal(p)
	}
	select {
	case <-s.Detached():
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat timeout did not disconnect")
	}
	s.mu.Lock()
	deadline := s.expires
	s.mu.Unlock()
	s.failed(b, io.EOF)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stats.State != session.StateDetached || !s.expires.Equal(deadline) {
		t.Fatal("duplicate disconnect extended grace period")
	}
}
