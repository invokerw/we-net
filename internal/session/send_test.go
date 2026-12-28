package session

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/reliable"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func TestSendBufferOverflowClosesSession(t *testing.T) {
	for _, offline := range []bool{false, true} {
		conn := newPipe(reliable.DefaultBufferSize)
		s := start(t, conn)
		if offline {
			s.Disconnect(conn)
		}
		if cap(s.sendCh) != 2*reliable.DefaultBufferSize {
			t.Fatal(cap(s.sendCh))
		}
		for range reliable.DefaultBufferSize {
			if err := s.Send(&pb.GameData{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Send(&pb.GameData{}); !errors.Is(err, reliable.ErrBufferFull) || s.State() != session.StateClosed {
			t.Fatal("overflow must close the session", err, s.State())
		}
		select {
		case <-s.CloseChan():
		default:
			t.Fatal("close not signalled")
		}
	}
}

func TestConcurrentSendAndAck(t *testing.T) {
	const count = reliable.DefaultBufferSize
	conn := newPipe(count)
	s := start(t, conn)
	var wg sync.WaitGroup
	for range count {
		wg.Go(func() {
			if err := s.Send(&pb.GameData{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for i := range count {
		if p := read(t, conn); p.Seq != uint32(i+1) {
			t.Fatal("out of order", p)
		}
	}
	if err := s.HandlePacket(conn, codec.NewAckPacket(count)); err != nil || s.sendBuffer.Size() != 0 {
		t.Fatal(err)
	}
	if err := s.Send(&pb.GameData{}); err != nil || read(t, conn).Seq != count+1 {
		t.Fatal("ACK did not release capacity", err)
	}
}

func TestFullSendQueueClosesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newPipe(0)
		s := start(t, conn)
		ping := codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, nil)
		if err := s.HandlePacket(conn, ping); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // 第一条心跳响应阻塞在写入。
		for range cap(s.sendCh) {
			if err := s.HandlePacket(conn, ping); err != nil {
				t.Fatal(err)
			}
		}
		if s.sendBuffer.Size() != 0 || s.Send(&pb.GameData{}) == nil || s.State() != session.StateClosed {
			t.Fatal("expected queue overflow")
		}
	})
}

// 旧连接已取走第一帧，在新连接重放成功后才返回写错误。
type delayedWrite struct {
	*pipe
	release chan struct{}
}

func (d *delayedWrite) WriteRecord(context.Context, []byte) error {
	<-d.release
	return io.ErrShortWrite
}

func TestLateWriteAfterReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := &delayedWrite{newPipe(0), make(chan struct{})}
		s := start(t, old)
		defer s.Close()
		if err := s.Send(&pb.GameData{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := s.HandlePacket(old, codec.NewAppPacket(1, 0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		if err := s.Send(&pb.GameData{}); err != nil {
			t.Fatal(err)
		}
		packets := s.sendBuffer.GetAll()
		if len(s.sendCh) != 1 || packets[0].Ack != 0 || packets[1].Ack != 1 {
			t.Fatal("wrong queued packets", packets)
		}
		s.Disconnect(old)
		next := newPipe(4)
		_, err := s.ResumeWithHandshake(t.Context(), next, 0, nil)
		close(old.release)
		synctest.Wait()
		if err != nil || s.State() != session.StateConnected || packets[0].Ack != 0 || len(next.out) != 2 {
			t.Fatal("stale writer changed connection or replay history", err)
		}
		for seq := uint32(1); seq <= 2; seq++ {
			if p := read(t, next); p.Seq != seq || p.Ack != 1 {
				t.Fatal(p)
			}
		}
		if err := s.Send(&pb.GameData{}); err != nil || read(t, next).Seq != 3 {
			t.Fatal("incorrect progress after replay", err)
		}
	})
}
