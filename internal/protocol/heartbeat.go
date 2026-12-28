package protocol

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

func heartbeatRequest(tick time.Time, ack uint32) *codec.Packet {
	payload, _ := proto.Marshal(&pb.HeartbeatReq{Timestamp: tick.UnixMilli()})
	return codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, ack, payload)
}

func (s *Session) handleHeartbeatPacket(p *codec.Packet) (*codec.Packet, error) {
	if s.cfg.Client {
		if p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_RESP) || proto.Unmarshal(p.Payload, new(pb.HeartbeatResp)) != nil {
			return nil, session.ProtocolError
		}
		return nil, nil
	}
	req := new(pb.HeartbeatReq)
	if p.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) || proto.Unmarshal(p.Payload, req) != nil {
		return nil, session.ProtocolError
	}
	payload, _ := proto.Marshal(&pb.HeartbeatResp{ClientTimestamp: req.Timestamp, ServerTimestamp: time.Now().UnixMilli()})
	return codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, s.recvTracker.LastSeq(), payload), nil
}
