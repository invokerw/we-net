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

// 测试链路由通道容量模拟传输缓冲区，读写都响应取消。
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
	return s, activeBinding(s)
}
func activeBinding(s *Session) *binding {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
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
	s.handlePacket(old, codec.NewAppPacket(1, 2, 0, nil))
	s.handlePacket(old, codec.NewAppPacket(1, 0, 0, []byte{0xff}))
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

func TestCloseInterruptsBlockedReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := start(t, config(), pipe{})
		s.failed(b, io.EOF)
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- s.Resume(t.Context(), pipe{}, 0, nil) }()
		synctest.Wait()
		if s.State() != session.StateResuming {
			t.Fatal("missing blocked replay")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Fatal("close did not interrupt replay", err)
		}
		if err := <-result; !errors.Is(err, session.SessionGone) || s.Stats().Generation != 1 {
			t.Fatal("candidate revived closed session", err, s.Stats())
		}
	})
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

func TestInvalidPacketDoesNotAdvanceReceive(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    *codec.Packet
		want error
	}{
		{"bad protobuf", codec.NewAppPacket(2, 0, 0, []byte{0xff}), session.ProtocolError},
		{"duplicate", codec.NewAppPacket(1, 0, 0, nil), session.ProtocolError},
		{"gap", codec.NewAppPacket(3, 0, 0, nil), session.ProtocolError},
		{"future ack", codec.NewAckPacket(1), session.ProtocolError},
		{"app with future ack", codec.NewAppPacket(2, 1, 0, nil), session.ProtocolError},
		{"wrong heartbeat", codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, 0, nil), session.ProtocolError},
		{"second auth", codec.NewSessionPacket(pb.SessionMsgId_SESSION_AUTH, nil), session.ProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, b := start(t, config(), pipe{})
			s.handlePacket(b, codec.NewAppPacket(1, 0, 0, nil))
			s.handlePacket(b, tc.p)
			if s.State() != session.StateClosed || s.Received() != 1 || !errors.Is(s.cause, tc.want) {
				t.Fatal(s.Stats(), s.cause)
			}
		})
	}
}

func TestSendRejectAndHeartbeat(t *testing.T) {
	cfg := config()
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
	if err := s.Send(ctx, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if got := s.Stats().SendBufBytes; got != 7 {
		t.Fatalf("buffered bytes = %d, want 7", got)
	}
	if read(t, conn.out).Seq != 1 || read(t, conn.out).Seq != 2 {
		t.Fatal("send allocated a gap")
	}
	req, _ := proto.Marshal(&pb.HeartbeatReq{Timestamp: 100})
	s.handlePacket(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 2, req))
	p := read(t, conn.out)
	resp := new(pb.HeartbeatResp)
	if p.Type != pb.PacketType_PACKET_HEARTBEAT || p.Seq != 0 || proto.Unmarshal(p.Payload, resp) != nil || resp.ClientTimestamp != 100 || resp.ServerTimestamp == 0 {
		t.Fatal(p)
	}
	if st := s.Stats(); st.SendBufBytes != 0 || st.Acked != 2 || st.Enqueued != 2 {
		t.Fatal(st)
	}
}

func TestHeartbeatReleasesSendHistory(t *testing.T) {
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
		if err := s.Send(t.Context(), []byte{3}); err != nil || read(t, conn.out).Seq != 3 {
			t.Fatal("full history blocked send", err)
		}
		if st := s.Stats(); st.State != session.StateActive || st.OldestUnacked != time.Second || st.Enqueued != 3 || st.Acked != 0 || st.SendBufBytes != 6 {
			t.Fatal("eviction changed confirmation progress", st)
		}
		s.handlePacket(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 1, nil))
		if read(t, conn.out).Type != pb.PacketType_PACKET_HEARTBEAT || s.Stats().Acked != 1 || s.sendBuffer.MinSeq() != 2 {
			t.Fatal("late heartbeat ACK changed retained packets", s.Stats())
		}
		s.handlePacket(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 3, nil))
		s.handlePacket(b, codec.NewAckPacket(2))
		if st := s.Stats(); st.State != session.StateActive || st.Acked != 3 || st.SendBufBytes != 0 || st.OldestUnacked != 0 {
			t.Fatal("wrong cumulative ACK after eviction", st)
		}
	})
}

func TestDuplexReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 16
		up, down := make(chan []byte, count), make(chan []byte, count)
		var ends [2]*Session
		for i := range ends {
			cfg := config()
			cfg.Client = i == 0
			old := pipe{out: make(chan []byte, count)}
			s, b := start(t, cfg, old)
			for j := range count {
				if err := s.Send(t.Context(), bytes.Repeat([]byte{byte(j)}, 4096)); err != nil {
					t.Fatal(err)
				}
				read(t, old.out)
			}
			s.failed(b, io.EOF)
			ends[i] = s
		}
		for i, conn := range []pipe{{down, up}, {up, down}} {
			if err := ends[i].Resume(t.Context(), conn, 0, nil); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		for _, s := range ends {
			if st := s.Stats(); st.Acked != 0 || st.Retransmits != count || st.Received != count {
				t.Fatal("unexpected progress before heartbeat", st)
			}
		}
		time.Sleep(config().Heartbeat)
		synctest.Wait()
		for _, s := range ends {
			if st := s.Stats(); st.Acked != count || st.SendBufBytes != 0 {
				t.Fatal("heartbeat did not confirm both directions", st)
			}
		}
	})
}

// 两端都要先写后读，传输层没有缓冲时必须由握手时限终止本次恢复。
func TestDuplexReplayTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		up, down := make(chan []byte), make(chan []byte)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var ends [2]*Session
		results := make(chan error, 2)
		for i, conn := range []pipe{{down, up}, {up, down}} {
			cfg := config()
			cfg.Client = i == 0
			s, old := start(t, cfg, pipe{})
			s.failed(old, io.EOF)
			if err := s.Send(t.Context(), []byte("offline")); err != nil {
				t.Fatal(err)
			}
			ends[i] = s
			go func() { results <- s.Resume(ctx, conn, 0, nil) }()
		}
		for range ends {
			if err := <-results; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("unbuffered replay should time out", err)
			}
		}
		for _, s := range ends {
			if st := s.Stats(); st.State != session.StateDetached || st.Generation != 1 || st.Sent != 0 || s.sendBuffer.Size() != 1 {
				t.Fatal("blocked replay committed the connection or lost history", st)
			}
		}
	})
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
	if s.State() != session.StateDetached || !s.expires.Equal(deadline) {
		t.Fatal("duplicate disconnect extended grace period")
	}
}
