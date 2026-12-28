package protocol

import (
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/reliable"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func TestConcurrentSendAndReplayFullWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 32
		cfg := config()
		cfg.Limits.SendMessages = capacity
		conn := pipe{out: make(chan []byte)}
		s, b := start(t, cfg, conn)
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // 第一条已出队，阻塞在写入。后续只能填满 sendCh。
		var wg sync.WaitGroup
		results := make([]error, 2*cap(s.sendCh))
		for i := range results {
			wg.Go(func() { results[i] = s.Send(t.Context(), []byte{byte(i)}) })
		}
		wg.Wait()
		accepted := make(map[byte]bool)
		for i, err := range results {
			switch err {
			case nil:
				accepted[byte(i)] = true
			case session.ErrWouldBlock:
			default:
				t.Fatal(err)
			}
		}
		total := 1 + cap(s.sendCh)
		if st := s.Stats(); len(accepted) != cap(s.sendCh) || st.Enqueued != uint64(total) || st.Acked != 0 || st.State != session.StateActive || s.sendSeq.Current() != uint32(total) {
			t.Fatal("unexpected send backpressure", st)
		}
		if s.sendBuffer.Size() != capacity || s.sendBuffer.MinSeq() != uint32(total-capacity+1) || s.sendBuffer.MaxSeq() != uint32(total) {
			t.Fatal("wrong retained window")
		}
		if read(t, conn.out).Seq != 1 {
			t.Fatal("missing first packet")
		}
		for seq := 2; seq <= total; seq++ {
			p := read(t, conn.out)
			msg := new(pb.GameData)
			if p.Seq != uint32(seq) || proto.Unmarshal(p.Payload, msg) != nil || len(msg.Payload) != 1 || !accepted[msg.Payload[0]] {
				t.Fatal("missing or duplicated queued message", seq, p)
			}
			delete(accepted, msg.Payload[0])
		}
		if err := s.Send(t.Context(), nil); err != nil || read(t, conn.out).Seq != uint32(total+1) {
			t.Fatal("retry after queue drained", err, s.Stats())
		}
		synctest.Wait()
		total++
		s.failed(b, io.EOF)
		floor := uint32(total - capacity)
		next := pipe{out: make(chan []byte, capacity)}
		if err := s.Resume(t.Context(), next, floor-1, func(uint32) error {
			t.Fatal("accepted a resume with missing history")
			return nil
		}); err != session.CursorMismatch || s.State() != session.StateDetached {
			t.Fatal(err, s.Stats())
		}
		if err := s.Resume(t.Context(), next, floor, nil); err != nil {
			t.Fatal(err)
		}
		for i := range capacity {
			if p := read(t, next.out); p.Seq != floor+1+uint32(i) {
				t.Fatal("wrong replay order", p)
			}
		}
		synctest.Wait()
		if st := s.Stats(); st.Acked != uint64(floor) || st.Retransmits != capacity || st.Sent != uint64(total+capacity) || len(next.out) != 0 {
			t.Fatal("incorrect replay count", st)
		}
	})
}

func TestFullSendQueueDoesNotConsumeSequence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 1
		conn := pipe{out: make(chan []byte)}
		s, b := start(t, cfg, conn)
		ping := codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, nil)
		s.handlePacket(b, ping)
		synctest.Wait() // 第一条心跳响应卡在写入，后面的响应填满队列。
		for range cap(s.sendCh) {
			s.handlePacket(b, ping)
		}
		if err := s.SendGameData(t.Context(), &pb.GameData{Payload: []byte("retry")}); err != session.ErrWouldBlock {
			t.Fatal("expected queue backpressure", err)
		}
		if st := s.Stats(); st.State != session.StateActive || st.Enqueued != 0 || s.sendSeq.Current() != 0 || s.sendBuffer.Size() != 0 {
			t.Fatal("queue rejection changed history", st)
		}
		for range cap(s.sendCh) + 1 {
			if p := read(t, conn.out); p.Type != pb.PacketType_PACKET_HEARTBEAT {
				t.Fatal("unexpected packet", p)
			}
		}
		if err := s.Send(t.Context(), []byte("retry")); err != nil || read(t, conn.out).Seq != 1 {
			t.Fatal("retry after queue drained", err, s.Stats())
		}
	})
}

func TestHeartbeatQueueOverflowClosesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 1
		s, b := start(t, cfg, pipe{})
		ping := codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, nil)
		s.handlePacket(b, ping)
		synctest.Wait()
		for range cap(s.sendCh) + 1 {
			s.handlePacket(b, ping)
		}
		if s.State() != session.StateClosed || s.cause == nil {
			t.Fatal("expected control queue overflow", s.State(), s.cause)
		}
	})
}

func TestSendDrainsWithoutAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := pipe{out: make(chan []byte)}
		s, _ := start(t, config(), conn)
		for range 2 {
			if err := s.Send(t.Context(), []byte("payload")); err != nil {
				t.Fatal(err)
			}
		}
		read(t, conn.out)
		synctest.Wait()
		// 最后一帧已出队，但还没写完。单看队列长度会提前结束计时。
		if len(s.sendCh) != 0 || s.Stats().Sent != 1 {
			t.Fatal("unexpected last write state", s.Stats())
		}
		read(t, conn.out)
		synctest.Wait()
		if st := s.Stats(); st.Sent != 2 || st.Enqueued != st.Sent || st.Acked != 0 || s.sendBuffer.Size() != 2 {
			t.Fatal("write completion must be independent of recovery history", st)
		}
		if err := s.Close(t.Context()); err != nil || s.cause != nil {
			t.Fatal("close waited for peer", err, s.cause)
		}
	})
}

func TestOfflineSendEvictsHistoryWithoutBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 2
		s, b := start(t, cfg, pipe{})
		s.failed(b, io.EOF)
		for i := range 10 {
			if err := s.Send(t.Context(), []byte{byte(i)}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait() // 写协程离线时只清空队列。
		}
		if st := s.Stats(); st.State != session.StateDetached || st.Enqueued != 10 || st.Sent != 0 || st.Acked != 0 {
			t.Fatal("offline send changed connection or ACK progress", st)
		}
		if len(s.sendCh) != 0 || s.sendBuffer.MinSeq() != 9 || s.sendBuffer.MaxSeq() != 10 || s.sendBuffer.Size() != 2 {
			t.Fatal("wrong offline history")
		}
		// ACK 0 缺少前 8 条，ACK 8 则确认了从未写出的消息，均不能接续。
		for _, ack := range []uint32{0, 8} {
			if err := s.Resume(t.Context(), pipe{}, ack, nil); err != session.CursorMismatch || s.State() != session.StateDetached {
				t.Fatal("unexpected offline resume", ack, err, s.Stats())
			}
		}
	})
}

func TestResumeWaitsForReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Client = true
		cfg.Heartbeat = 10 * time.Millisecond
		cfg.Limits.SendMessages = 2
		s, old := start(t, cfg, pipe{})
		s.failed(old, io.EOF)
		for range 2 {
			if err := s.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
		}
		conn := pipe{out: make(chan []byte)}
		result := make(chan error, 1)
		go func() { result <- s.Resume(t.Context(), conn, 0, nil) }()
		for seq := uint32(1); seq <= 3; seq++ {
			synctest.Wait()
			time.Sleep(2 * cfg.Heartbeat)
			if s.State() != session.StateResuming || len(result) != 0 || activeBinding(s) != nil {
				t.Fatal("committed before replay finished", s.Stats())
			}
			if seq == 1 { // 淘汰第一条，当前快照仍需写完前两条。
				if err := s.Send(t.Context(), []byte("during replay")); err != nil {
					t.Fatal(err)
				}
			}
			if p := read(t, conn.out); p.Type != pb.PacketType_PACKET_APP || p.Seq != seq {
				t.Fatal("unexpected replay", p)
			}
		}
		if err := <-result; err != nil || s.State() != session.StateActive || s.Stats().Sent != 3 {
			t.Fatal(err, s.Stats())
		}
		if p := read(t, conn.out); p.Type != pb.PacketType_PACKET_HEARTBEAT {
			t.Fatal("stale queued message after replay", p)
		}
	})
}

func TestResumeRejectsEvictionDuringReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 1
		s, b := start(t, cfg, pipe{})
		s.failed(b, io.EOF)
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		next := pipe{out: make(chan []byte)}
		result := make(chan error, 1)
		go func() { result <- s.Resume(t.Context(), next, 0, nil) }()
		synctest.Wait() // 第一条快照在写，后续第三条会覆盖第二条。
		for range 2 {
			if err := s.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
		}
		if p := read(t, next.out); p.Seq != 1 {
			t.Fatal("wrong snapshot", p)
		}
		if err := <-result; err != session.CursorMismatch || s.State() != session.StateDetached || s.Stats().Acked != 0 || s.sendBuffer.MinSeq() != 3 {
			t.Fatal("resume skipped missing packet", err, s.Stats())
		}
	})
}

func TestSessionPacketQueueAndHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		s, b := start(t, cfg, pipe{})
		queue := s.sendCh
		if cfg.Limits.SendMessages != reliable.DefaultBufferSize || cap(queue) != 2*cfg.Limits.SendMessages {
			t.Fatal("wrong default window", cfg.Limits, cap(queue))
		}
		if err := s.Send(t.Context(), []byte("one")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // 写协程阻塞在第一帧，第二帧留在队列中。
		s.handlePacket(b, codec.NewAppPacket(1, 0, 0, nil))
		if err := s.Send(t.Context(), []byte("two")); err != nil {
			t.Fatal(err)
		}
		packets := s.sendBuffer.GetAll()
		if len(packets) != 2 || packets[0].Ack != 0 || packets[1].Ack != 1 || packets[1].Seq != 2 {
			t.Fatal("history must hold complete packets", packets)
		}
		if len(queue) != 1 || <-queue != packets[1] {
			t.Fatal("queue and history must share the APP packet")
		}
		s.failed(b, io.EOF)
		next := pipe{out: make(chan []byte, 4)}
		if err := s.Resume(t.Context(), next, 0, nil); err != nil {
			t.Fatal(err)
		}
		for seq := uint32(1); seq <= 2; seq++ {
			p := read(t, next.out)
			if p.Seq != seq || p.Ack != 1 {
				t.Fatal(p)
			}
		}
		synctest.Wait()
		if s.sendCh != queue || packets[0].Ack != 0 || len(next.out) != 0 || s.Stats().Retransmits != 1 {
			t.Fatal("queue replaced, replay duplicated, or original packet modified", s.Stats())
		}
	})
}

func TestAckCannotFreeQueuedPacket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, b := start(t, config(), pipe{})
		for range 2 {
			if err := s.Send(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		s.handlePacket(b, codec.NewAppPacket(1, 2, 0, nil))
		if st := s.Stats(); st.Acked != 0 || st.Received != 0 || st.State != session.StateClosed || !errors.Is(s.cause, session.ProtocolError) {
			t.Fatal("accepted ACK for unattempted message", st)
		}
	})
}

func TestHeartbeatResponsesShareQueueInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config()
		cfg.Limits.SendMessages = 2
		conn := pipe{out: make(chan []byte)}
		s, b := start(t, cfg, conn)
		if err := s.Send(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for i := range 2 {
			payload, err := proto.Marshal(&pb.HeartbeatReq{Timestamp: int64(i + 1)})
			if err != nil {
				t.Fatal(err)
			}
			s.handlePacket(b, codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, 0, payload))
		}
		if err := s.Send(t.Context(), nil); err != nil || s.sendBuffer.Size() != 2 {
			t.Fatal(err)
		}
		if p := read(t, conn.out); p.Seq != 1 {
			t.Fatal(p)
		}
		for i := range 2 {
			p := read(t, conn.out)
			resp := new(pb.HeartbeatResp)
			if p.Type != pb.PacketType_PACKET_HEARTBEAT || proto.Unmarshal(p.Payload, resp) != nil || resp.ClientTimestamp != int64(i+1) {
				t.Fatal(p, resp)
			}
		}
		if p := read(t, conn.out); p.Seq != 2 {
			t.Fatal(p)
		}
	})
}
