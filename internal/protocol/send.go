package protocol

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (s *Session) Send(ctx context.Context, payload []byte) error {
	return s.SendGameData(ctx, &pb.GameData{Payload: payload})
}

func (s *Session) SendGameData(ctx context.Context, msg *pb.GameData) error {
	if msg == nil {
		return errors.New("session: nil GameData")
	}
	if proto.Size(msg) > s.cfg.MaxPlain {
		return session.ErrTooLarge
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.State() == session.StateClosed || s.kick != nil {
		return session.ErrClosed
	}
	return s.sendAppPacket(uint16(pb.AppMsgID_APP_GAME_DATA), payload)
}

// 调用方持有 mu。只有发送队列满才背压，拒绝时不分配序号、不淘汰历史。
func (s *Session) sendAppPacket(msgID uint16, payload []byte) error {
	if len(s.sendCh) == cap(s.sendCh) {
		return session.ErrWouldBlock
	}
	p := codec.NewAppPacket(s.sendSeq.Next(), s.recvTracker.LastSeq(), msgID, payload)
	if err := s.sendBuffer.Push(p); err != nil {
		s.finishLocked(err)
		return err
	}
	// 所有入队操作都持有 mu，容量检查后只有写协程能取走包。
	s.sendCh <- p
	s.stats.Enqueued++
	return nil
}

// 心跳响应没有业务调用方可以重试，沿用控制包积压时的关闭策略。
func (s *Session) enqueueHeartbeatLocked(p *codec.Packet) error {
	select {
	case s.sendCh <- p:
		return nil
	default:
		err := errors.New("session: send queue full")
		s.finishLocked(err)
		return err
	}
}

func (s *Session) sendLoop() {
	var heartbeat <-chan time.Time
	if s.cfg.Client {
		ticker := time.NewTicker(s.cfg.Heartbeat)
		defer ticker.Stop()
		heartbeat = ticker.C
	}
	for {
		select {
		case <-s.ctx.Done():
			return
		case p := <-s.sendCh:
			s.writeQueued(p)
		case tick := <-heartbeat:
			s.writeQueued(heartbeatRequest(tick, s.recvTracker.LastSeq()))
		}
	}
}

func (s *Session) writeQueued(p *codec.Packet) {
	s.mu.Lock()
	b := s.active
	if b == nil {
		s.mu.Unlock()
		return
	}
	// 旧连接可能已有包出队、尚在等待 mu。交接标记之前的包都已在恢复时处理。
	if b.barrier != nil {
		if p == b.barrier {
			b.barrier = nil
		}
		s.mu.Unlock()
		return
	}
	if s.kick != nil {
		p = s.kick
	}
	if p.Type == pb.PacketType_PACKET_APP {
		s.attempted++
	}
	s.mu.Unlock()

	if err := s.writePacket(b.ctx, b.link, p); err != nil {
		s.failed(b, err)
		return
	}
	switch p.Type {
	case pb.PacketType_PACKET_SESSION:
		s.Terminate(nil)
	case pb.PacketType_PACKET_APP:
		b.sent.Add(1)
	}
}

func (s *Session) writePacket(ctx context.Context, link Link, p *codec.Packet) error {
	frame, err := s.codec.EncodePacket(p)
	if err != nil {
		return session.ProtocolError
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	return link.WriteRecord(ctx, frame)
}
