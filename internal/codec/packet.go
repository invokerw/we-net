// Package codec 负责帧边界、包头校验和 APP 载荷压缩。
package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/invokerw/we-net/proto"
)

const (
	// 包头大小: Length(4) + Seq(4) + Ack(4) + Type(1) + Flags(1) + MsgID(2) = 16 bytes
	HeaderSize = 16
	// 最大包大小 64KB
	MaxPacketSize = 64 * 1024
	// 最大 payload 大小，确保 Length(不含自身4字节) 不超过 MaxPacketSize。
	MaxPayloadSize = MaxPacketSize - (HeaderSize - 4)

	// FlagCompressed marks a packet whose wire payload is compressed.
	FlagCompressed byte = 1 << 0

	flagsReservedMask byte = ^FlagCompressed
)

// Packet 数据包
type Packet struct {
	Seq     uint32           // 发送序列号
	Ack     uint32           // 确认序列号
	Type    proto.PacketType // 包类型
	Flags   byte             // 包标记位
	MsgID   uint16           // 消息ID
	Payload []byte           // 消息体
}

// NewAppPacket 创建数据包
func NewAppPacket(seq, ack uint32, msgID uint16, payload []byte) *Packet {
	return &Packet{
		Seq:     seq,
		Ack:     ack,
		Type:    proto.PacketType_PACKET_APP,
		MsgID:   msgID,
		Payload: payload,
	}
}

// NewAckPacket 创建确认包
func NewAckPacket(ack uint32) *Packet {
	return &Packet{
		Ack:  ack,
		Type: proto.PacketType_PACKET_ACK,
	}
}

// NewHeartbeatPacket 创建心跳包
func NewHeartbeatPacket(msgID proto.HeartbeatMsgId, ack uint32, payload []byte) *Packet {
	return &Packet{
		Ack:     ack,
		Type:    proto.PacketType_PACKET_HEARTBEAT,
		MsgID:   uint16(msgID),
		Payload: payload,
	}
}

// NewHandshakePacket 创建链路握手包，不占用会话序号。
func NewHandshakePacket(id proto.HandshakeMsgId, payload []byte) *Packet {
	return &Packet{Type: proto.PacketType_PACKET_HANDSHAKE, MsgID: uint16(id), Payload: payload}
}

// NewSessionPacket 创建会话层包 (Auth/Resume/Kickout)
func NewSessionPacket(sessionMsgType proto.SessionMsgId, payload []byte) *Packet {
	return &Packet{
		Type:    proto.PacketType_PACKET_SESSION,
		MsgID:   uint16(sessionMsgType),
		Payload: payload,
	}
}

// Validate 检查不依赖方向和握手阶段的约束。SESSION 的进度放在消息体内。
func (p *Packet) Validate() error {
	if p == nil {
		return fmt.Errorf("nil packet")
	}
	if p.Flags&flagsReservedMask != 0 || p.Type != proto.PacketType_PACKET_APP && p.Flags != 0 {
		return fmt.Errorf("invalid flags %#x for type %d", p.Flags, p.Type)
	}
	switch p.Type {
	case proto.PacketType_PACKET_APP:
		if p.Seq != 0 && p.MsgID == uint16(proto.AppMsgID_APP_GAME_DATA) {
			return nil
		}
	case proto.PacketType_PACKET_ACK:
		if p.Seq == 0 && p.MsgID == 0 && len(p.Payload) == 0 {
			return nil
		}
	case proto.PacketType_PACKET_HEARTBEAT:
		if p.Seq == 0 && p.MsgID <= uint16(proto.HeartbeatMsgId_HEARTBEAT_RESP) {
			return nil
		}
	case proto.PacketType_PACKET_SESSION:
		if p.Seq == 0 && p.Ack == 0 && p.MsgID <= uint16(proto.SessionMsgId_SESSION_KICKOUT) {
			return nil
		}
	case proto.PacketType_PACKET_HANDSHAKE:
		if p.Seq == 0 && p.Ack == 0 && p.MsgID <= uint16(proto.HandshakeMsgId_HANDSHAKE_KEY_ACK) {
			return nil
		}
	}
	return fmt.Errorf("invalid packet header: type=%d, msgID=%d, seq=%d, ack=%d", p.Type, p.MsgID, p.Seq, p.Ack)
}

// encode 将包编码为字节
func (p *Packet) encode() []byte {
	payloadLen := len(p.Payload)
	totalLen := HeaderSize + payloadLen - 4 // Length 字段不含自身

	buf := make([]byte, HeaderSize+payloadLen)

	// Length (不含自身4字节)
	binary.BigEndian.PutUint32(buf[0:4], uint32(totalLen))
	// Seq
	binary.BigEndian.PutUint32(buf[4:8], p.Seq)
	// Ack
	binary.BigEndian.PutUint32(buf[8:12], p.Ack)
	// Type
	buf[12] = byte(p.Type)
	// Flags
	buf[13] = p.Flags
	// MsgID
	binary.BigEndian.PutUint16(buf[14:16], p.MsgID)
	// Payload
	copy(buf[HeaderSize:], p.Payload)

	return buf
}

// DecodeFrame 校验帧长和帧头，保留原始载荷，握手阶段可直接拒绝非握手帧。
func DecodeFrame(data []byte) (*Packet, error) {
	if len(data) < HeaderSize || len(data) > MaxPacketSize+4 || int(binary.BigEndian.Uint32(data)) != len(data)-4 {
		return nil, fmt.Errorf("invalid frame length: %d bytes", len(data))
	}

	p := &Packet{
		Seq:     binary.BigEndian.Uint32(data[4:8]),
		Ack:     binary.BigEndian.Uint32(data[8:12]),
		Type:    proto.PacketType(data[12]),
		Flags:   data[13],
		MsgID:   binary.BigEndian.Uint16(data[14:16]),
		Payload: data[HeaderSize:len(data):len(data)],
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}

	return p, nil
}
