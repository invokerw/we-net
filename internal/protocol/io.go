package protocol

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/reliable"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func (s *Session) readLoop(b *binding) {
	defer b.link.Close()
	for {
		ctx, cancel := context.WithTimeout(b.ctx, s.cfg.Timeout)
		p, err := Read(ctx, b.link)
		cancel()
		if err != nil {
			s.failed(b, err)
			return
		}
		if !s.receive(b, p) {
			return
		}
	}
}

// 先完整解析消息，再在同一临界区内复核连接、确认发送历史和提交接收进度。
func (s *Session) receive(b *binding, p *codec.Packet) bool {
	var data *pb.GameData
	var pong *codec.Packet
	var cause error
	switch p.Type {
	case pb.PacketType_PACKET_APP:
		data = new(pb.GameData)
		if len(p.Payload) > s.cfg.MaxPlain || proto.Unmarshal(p.Payload, data) != nil {
			cause = session.ProtocolError
		}
	case pb.PacketType_PACKET_HEARTBEAT:
		if s.cfg.Client {
			if p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_RESP) || proto.Unmarshal(p.Payload, new(pb.HeartbeatResp)) != nil {
				cause = session.ProtocolError
			}
		} else {
			req := new(pb.HeartbeatReq)
			if p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) || proto.Unmarshal(p.Payload, req) != nil {
				cause = session.ProtocolError
				break
			}
			payload, _ := proto.Marshal(&pb.HeartbeatResp{ClientTimestamp: req.Timestamp, ServerTimestamp: time.Now().UnixMilli()})
			pong = codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, 0, payload)
		}
	case pb.PacketType_PACKET_ACK:
	case pb.PacketType_PACKET_SESSION:
		notify := new(pb.KickoutNotify)
		if !s.cfg.Client || p.MsgID != uint16(pb.SessionMsgId_SESSION_KICKOUT) || proto.Unmarshal(p.Payload, notify) != nil {
			cause = session.ProtocolError
		} else {
			cause = &session.KickoutError{Notify: notify}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != b {
		return false
	}
	if s.kick != nil {
		return true
	}
	if data != nil && !s.recv.Expected(p.Seq) {
		if p.Seq == s.recv.LastSeq() {
			s.stats.Duplicates++
		}
		cause = session.ProtocolError
	}
	if cause == nil {
		cause = s.ackLocked(p.Ack)
	}
	if cause != nil {
		s.finishLocked(cause)
		return false
	}
	if data != nil {
		if !s.enqueueLocked(event{data: data}) {
			return false
		}
		s.recv.Receive(p.Seq)
		s.stats.Received++
		b.ackPending = true
		b.signal()
	}
	if pong != nil {
		b.heartbeat = pong
		b.signal()
	}
	return true
}

// 每条连接只有一个写入者。wake 只表示需要检查历史，不保存消息或旧包头。
func (s *Session) writeLoop(b *binding) {
	defer b.link.Close()
	var heartbeat <-chan time.Time
	if s.cfg.Client {
		ticker := time.NewTicker(s.cfg.Heartbeat)
		defer ticker.Stop()
		heartbeat = ticker.C
	}
	for {
		var tick time.Time
		select {
		case <-b.ctx.Done():
			return
		case tick = <-heartbeat:
		case <-b.wake:
		}
		p, replay := s.nextPacket(b, tick)
		if p == nil {
			continue
		}
		frame, err := s.codec.EncodePacket(p)
		if err != nil {
			s.failed(b, session.ProtocolError)
			return
		}
		ctx, cancel := context.WithTimeout(b.ctx, s.cfg.Timeout)
		err = b.link.WriteRecord(ctx, frame)
		cancel()
		if err != nil {
			s.failed(b, err)
			return
		}
		s.mu.Lock()
		if s.active != b {
			s.mu.Unlock()
			return
		}
		if p == s.kick {
			s.finishLocked(nil)
		} else if p.Type == pb.PacketType_PACKET_APP {
			b.next++
			s.stats.Sent++
			if replay {
				s.stats.Retransmits++
			}
		}
		if b.next <= s.history.Accepted() {
			b.signal()
		}
		s.mu.Unlock()
	}
}

func (s *Session) nextPacket(b *binding, tick time.Time) (*codec.Packet, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != b {
		return nil, false
	}
	if s.kick != nil {
		return s.kick, false
	}
	ack := s.recv.LastSeq()
	pending := b.ackPending
	b.ackPending = false
	if !tick.IsZero() {
		payload, _ := proto.Marshal(&pb.HeartbeatReq{Timestamp: tick.UnixMilli()})
		return codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, ack, payload), false
	}
	if p := b.heartbeat; p != nil {
		b.heartbeat = nil
		p.Ack = ack
		return p, false
	}
	b.next = max(b.next, s.history.Acked()+1)
	if payload, replay, ok := s.history.Attempt(b.next); ok {
		return codec.NewAppPacket(reliable.Seq(b.next), ack, uint16(pb.AppMsgID_APP_GAME_DATA), payload), replay
	}
	if pending {
		return codec.NewAckPacket(ack), false
	}
	return nil, false
}
