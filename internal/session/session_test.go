package session

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

// 可控容量模拟传输缓冲，关闭和取消均能打断写入。
type pipe struct {
	out    chan []byte
	closed chan struct{}
	once   sync.Once
}

func newPipe(capacity int) *pipe {
	return &pipe{out: make(chan []byte, capacity), closed: make(chan struct{})}
}

func (p *pipe) ReadRecord(context.Context) ([]byte, error) { return nil, io.EOF }
func (p *pipe) WriteRecord(ctx context.Context, data []byte) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return io.ErrClosedPipe
	case p.out <- bytes.Clone(data):
		return nil
	}
}
func (p *pipe) Close() error {
	p.once.Do(func() { close(p.closed) })
	return nil
}

var packetCodec = codec.NewPacketCodec(codec.CompressionConfig{})

func start(t *testing.T, conn protocol.Link) *SessionImpl {
	t.Helper()
	s := NewSession(1, conn, packetCodec, nil)
	t.Cleanup(s.Close)
	return s
}

func read(t *testing.T, p *pipe) *codec.Packet {
	t.Helper()
	select {
	case frame := <-p.out:
		packet, err := packetCodec.DecodePacket(frame)
		if err != nil {
			t.Fatal(err)
		}
		return packet
	case <-time.After(time.Second):
		t.Fatal("missing frame")
		return nil
	}
}

func TestResumeWithHandshake(t *testing.T) {
	ctx := t.Context()
	first := newPipe(2)
	s := newManager(t).NewSession(first, "player", "profile")
	defer s.Close()
	s.SetUserData("bound")
	payload := []byte{1}
	if err := s.Send(0, payload); err != nil {
		t.Fatal(err)
	}
	payload[0] = 42
	if p := read(t, first); p.MsgID != 0 || !bytes.Equal(p.Payload, []byte{1}) {
		t.Fatal("mutable history", p)
	}
	payload[0] = 2
	if err := s.Send(102, payload); err != nil || read(t, first).Seq != 2 {
		t.Fatal(err)
	}
	if err := s.HandlePacket(first, codec.NewAppPacket(1, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	s.Disconnect(first)
	s.CloseConn(first) // 断开时已有一个包出队，处理它的读协程刚刚退出。
	payload[0] = 3
	if err := s.Send(103, payload); err != nil {
		t.Fatal(err)
	}
	payload[0] = 42 // 复用同一切片，重放时两条 APP 都应保留发送时的值。
	if replied, err := s.ResumeWithHandshake(ctx, newPipe(1), 4, nil); replied || !errors.Is(err, session.CursorMismatch) {
		t.Fatal("invalid resume position", replied, err)
	}
	next := newPipe(4)
	resumed := 0
	s.OnResume(func() {
		resumed++
		if s.Conn() != next || s.State() != session.StateConnected || s.GetUserData() != "bound" || s.AuthData() != "profile" {
			t.Fatal("callback before resume commit")
		}
	})
	replied, err := s.ResumeWithHandshake(ctx, next, 1, func(ack uint32) error {
		if ack != 1 || s.State() != session.StateResuming {
			t.Fatal(ack, s.State())
		}
		return protocol.WriteControl(ctx, next, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{
			Success: true, ServerReceived: ack,
		})
	})
	if !replied || err != nil || resumed != 1 || s.sendBuffer.MinSeq() != 2 || len(next.out) != 3 {
		t.Fatal("incomplete resume", replied, err, resumed)
	}
	if p := read(t, next); p.Type != pb.PacketType_PACKET_SESSION || p.MsgID != uint16(pb.SessionMsgId_SESSION_RESUME_ACK) {
		t.Fatal("not RESUME_ACK", p)
	}
	for seq := uint32(2); seq <= 3; seq++ {
		p := read(t, next)
		if p.Seq != seq || p.Ack != 1 || p.MsgID != 100+uint16(seq) || !bytes.Equal(p.Payload, []byte{byte(seq)}) {
			t.Fatal(p)
		}
	}
	s.Disconnect(first)
	s.CloseConn(first)
	if err := s.HandlePacket(first, codec.NewAppPacket(2, 3, 0, nil)); !errors.Is(err, session.ErrClosed) || s.LastSeq() != 1 || s.sendBuffer.Size() != 2 {
		t.Fatal("stale reader changed progress", err)
	}
	if _, err := s.ResumeWithHandshake(ctx, first, 0, nil); !errors.Is(err, session.Busy) || s.State() != session.StateConnected {
		t.Fatal(err)
	}
	if err := s.Send(0, nil); err != nil || read(t, next).Seq != 4 {
		t.Fatal("repeated replay", err)
	}
}

func TestCommitResumeReturnsCallbackAfterSuccess(t *testing.T) {
	first, next := newPipe(1), newPipe(1)
	s := start(t, first)
	s.Disconnect(first)
	var calls int
	s.OnResume(func() { calls++ })
	replied, notify, err := s.CommitResume(t.Context(), newPipe(1), 0, func(uint32) error { return io.ErrShortWrite })
	if !replied || notify != nil || !errors.Is(err, io.ErrShortWrite) || calls != 0 {
		t.Fatal("failed resume exposed a callback", err, calls)
	}
	replied, notify, err = s.CommitResume(t.Context(), next, 0, func(uint32) error { return nil })
	if !replied || notify == nil || err != nil || calls != 0 || s.Conn() != next || s.State() != session.StateConnected {
		t.Fatal("resume did not commit before notification", err, calls)
	}
	// 后续注册的回调仅对下一次恢复生效。
	s.OnResume(func() { t.Error("callback changed after commit") })
	notify()
	if calls != 1 {
		t.Fatal("missing resume notification")
	}
}

func TestResumeFailureKeepsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := newPipe(3)
		s := start(t, first)
		defer s.Close()
		for range 3 {
			if err := s.Send(0, nil); err != nil {
				t.Fatal(err)
			}
			read(t, first)
		}
		s.Disconnect(first)
		when := s.disconnectedAt
		time.Sleep(time.Second)
		s.Disconnect(first)
		if !when.Equal(s.disconnectedAt) {
			t.Fatal("repeated disconnect extended timeout")
		}
		if replied, err := s.ResumeWithHandshake(t.Context(), newPipe(1), 1, func(uint32) error { return io.ErrShortWrite }); !replied || !errors.Is(err, io.ErrShortWrite) {
			t.Fatal("attempted a second handshake response", replied, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		partial := newPipe(2)
		replied, err := s.ResumeWithHandshake(ctx, partial, 1, func(ack uint32) error {
			return protocol.WriteControl(ctx, partial, pb.SessionMsgId_SESSION_RESUME_ACK, &pb.SessionResumeAck{
				Success: true, ServerReceived: ack,
			})
		})
		if !replied || !errors.Is(err, context.DeadlineExceeded) || read(t, partial).Type != pb.PacketType_PACKET_SESSION || read(t, partial).Seq != 2 {
			t.Fatal("unexpected resume result", replied, err)
		}
		if s.State() != session.StateDisconnected || s.sendBuffer.Size() != 3 || s.disconnectedAt != when {
			t.Fatal("failed attempt committed progress")
		}
		next := newPipe(2)
		if _, err := s.ResumeWithHandshake(t.Context(), next, 1, nil); err != nil || read(t, next).Seq != 2 || read(t, next).Seq != 3 || s.sendBuffer.Size() != 2 {
			t.Fatal("lost replay suffix", err)
		}
	})
}

func TestKickoutEndsSession(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			conn := newPipe(1)
			s := start(t, conn)
			if blocked {
				for range 2 {
					if err := s.Send(0, nil); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
			}
			want := &pb.KickoutNotify{Reason: pb.KickoutReason_KICKOUT_MAINTENANCE, Message: "end"}
			err := s.Kickout(want)
			if blocked {
				if err == nil {
					t.Fatal("expected blocked kickout to fail")
				}
			} else {
				p := read(t, conn)
				notice := new(pb.KickoutNotify)
				if err != nil || p.MsgID != uint16(pb.SessionMsgId_SESSION_KICKOUT) || proto.Unmarshal(p.Payload, notice) != nil || !proto.Equal(notice, want) {
					t.Fatal(p, err)
				}
			}
			if s.State() != session.StateClosed || !errors.Is(s.Send(0, nil), session.ErrClosed) {
				t.Fatal("kickout did not close")
			}
		})
	}
}
