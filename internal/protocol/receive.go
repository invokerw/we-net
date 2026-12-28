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

// 同一个读协程执行消息、断线和恢复回调，新连接的消息不会越过旧回调。
func (s *Session) readLoop(b *binding) {
	for {
		s.readPackets(b)
		if s.ctx.Err() != nil {
			return
		}
		if b.deferRedial {
			s.notifyDetached()
		}
		s.cfg.Handler.OnDisconnect(s, context.Cause(b.ctx))
		select {
		case <-s.ctx.Done():
			return
		case b = <-s.resumed:
			if s.ctx.Err() != nil {
				return
			}
			s.cfg.Handler.OnReconnect(s)
		}
	}
}

func (s *Session) readPackets(b *binding) {
	for b.ctx.Err() == nil {
		p, err := s.readPacket(b)
		if err != nil {
			s.failed(b, err)
			return
		}
		s.handlePacket(b, p)
	}
}

func (s *Session) readPacket(b *binding) (*codec.Packet, error) {
	if s.cfg.ManagedTimeouts {
		return Read(b.ctx, b.link)
	}
	ctx, cancel := context.WithTimeout(b.ctx, s.cfg.Timeout)
	defer cancel()
	return Read(ctx, b.link)
}

// 编解码和业务处理都在锁外。只有当前连接可提交解码结果，包括协议错误。
func (s *Session) handlePacket(b *binding, p *codec.Packet) {
	var data *pb.GameData
	var pong *codec.Packet
	var err error
	switch p.Type {
	case pb.PacketType_PACKET_APP:
		data = new(pb.GameData)
		if len(p.Payload) > s.cfg.MaxPlain || proto.Unmarshal(p.Payload, data) != nil {
			err = session.ProtocolError
		}
	case pb.PacketType_PACKET_HEARTBEAT:
		pong, err = s.handleHeartbeatPacket(p)
	case pb.PacketType_PACKET_ACK:
	case pb.PacketType_PACKET_SESSION:
		err = s.handleSessionPacket(p)
	default:
		err = session.ProtocolError
	}
	if s.acceptPacket(b, p, pong, err) && data != nil {
		if err := s.handleDataPacket(data); err != nil {
			s.Terminate(err)
		}
	}
}

func (s *Session) handleDataPacket(data *pb.GameData) error {
	if h, ok := s.cfg.Handler.(session.GameDataHandler); ok {
		return h.OnGameData(s.ctx, s, data)
	}
	return s.cfg.Handler.OnMessage(s.ctx, s, data.Payload)
}

func (s *Session) handleSessionPacket(p *codec.Packet) error {
	notify := new(pb.KickoutNotify)
	if !s.cfg.Client || p.MsgID != uint16(pb.SessionMsgId_SESSION_KICKOUT) || proto.Unmarshal(p.Payload, notify) != nil {
		return session.ProtocolError
	}
	return &session.KickoutError{Notify: notify}
}

// 先验证 ACK 上界，防止尚未尝试写出的消息被确认。无效帧不提交任何进度。
func (s *Session) acceptPacket(b *binding, p, pong *codec.Packet, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != b || s.kick != nil {
		return false
	}
	pos, ok := reliable.AckPosition(p.Ack, s.attempted)
	if err == nil && !ok {
		err = session.ProtocolError
	}
	if err == nil && p.Type == pb.PacketType_PACKET_APP {
		if seqErr := s.recvTracker.Receive(p.Seq); seqErr != nil {
			if seqErr == reliable.ErrDuplicate {
				s.stats.Duplicates++
			}
			err = session.ProtocolError
		}
	}
	if err == nil && pos > s.stats.Acked {
		err = s.ackLocked(p.Ack, pos)
	}
	if err != nil {
		s.finishLocked(err)
		return false
	}
	s.lastRecv = time.Now()
	if p.Type == pb.PacketType_PACKET_APP {
		s.stats.Received++
	} else if pong != nil {
		return s.enqueueHeartbeatLocked(pong) == nil
	}
	return true
}
