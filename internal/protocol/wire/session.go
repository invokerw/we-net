package wire

import (
	"encoding/binary"

	"github.com/invokerw/we-net/session"
)

// 会话包的 MsgID。
const (
	Open     uint16 = 0x01
	OpenOK   uint16 = 0x02
	Resume   uint16 = 0x03
	ResumeOK uint16 = 0x04
	Ready    uint16 = 0x05
	ReadyOK  uint16 = 0x06
	Reject   uint16 = 0x07
	Close    uint16 = 0x08
	Ping     uint16 = 0x09
	Pong     uint16 = 0x0a
	CloseOK  uint16 = 0x0b
)

const (
	openOKSize   = 8 + 16 + 32     // epoch, SID, token
	resumeSize   = 16 + 32 + 8 + 8 // SID, token, txAck, txTried
	resumeOKSize = 8 + 8 + 8       // epoch, txAck, txTried
)

// validSessionPayload 按消息编号检查精确长度，再读取包体字段。
func (p Packet) validSessionPayload() bool {
	n := len(p.Payload)
	switch p.MsgID {
	case Open:
		return n == 0 && p.Ack == 0
	case OpenOK:
		return n == openOKSize && p.Ack == 0 && p.Epoch() == 1
	case Resume:
		return n == resumeSize && p.validSendProgress()
	case ResumeOK:
		return n == resumeOKSize && p.Epoch() > 1 && p.validSendProgress()
	case Ready, ReadyOK:
		return n == 8 && (p.Epoch() > 1 || (p.Epoch() == 1 && p.Ack == 0))
	case Reject:
		return n == 2 && p.Ack == 0 && p.Reason().Valid() && p.Reason() != session.ReceiveQueueFull
	case Close:
		return n == 2 && p.Reason().Valid()
	case Ping, Pong:
		return n == 8
	case CloseOK:
		return n == 0
	default:
		return false
	}
}

func (p Packet) validSendProgress() bool {
	ack, tried := p.SendProgress()
	return ack <= tried
}

func NewOpenPacket() Packet { return Packet{Type: TypeSession, MsgID: Open} }

func NewOpenOKPacket(sid session.ID, token [32]byte) Packet {
	b := make([]byte, openOKSize)
	binary.BigEndian.PutUint64(b, 1)
	copy(b[8:24], sid[:])
	copy(b[24:], token[:])
	return Packet{Type: TypeSession, MsgID: OpenOK, Payload: b}
}

func NewResumePacket(sid session.ID, token [32]byte, ack, txAck, txTried uint64) Packet {
	b := make([]byte, resumeSize)
	copy(b[:16], sid[:])
	copy(b[16:48], token[:])
	binary.BigEndian.PutUint64(b[48:56], txAck)
	binary.BigEndian.PutUint64(b[56:], txTried)
	return Packet{Type: TypeSession, MsgID: Resume, Ack: ack, Payload: b}
}

func NewResumeOKPacket(epoch, ack, txAck, txTried uint64) Packet {
	b := make([]byte, resumeOKSize)
	binary.BigEndian.PutUint64(b, epoch)
	binary.BigEndian.PutUint64(b[8:16], txAck)
	binary.BigEndian.PutUint64(b[16:], txTried)
	return Packet{Type: TypeSession, MsgID: ResumeOK, Ack: ack, Payload: b}
}

func NewReadyPacket(epoch, ack uint64) Packet {
	return Packet{Type: TypeSession, MsgID: Ready, Ack: ack, Payload: binary.BigEndian.AppendUint64(nil, epoch)}
}

func NewReadyOKPacket(epoch, ack uint64) Packet {
	return Packet{Type: TypeSession, MsgID: ReadyOK, Ack: ack, Payload: binary.BigEndian.AppendUint64(nil, epoch)}
}

func NewRejectPacket(reason session.Reason) Packet {
	return Packet{Type: TypeSession, MsgID: Reject, Payload: binary.BigEndian.AppendUint16(nil, uint16(reason))}
}

func NewClosePacket(reason session.Reason, ack uint64) Packet {
	return Packet{Type: TypeSession, MsgID: Close, Ack: ack, Payload: binary.BigEndian.AppendUint16(nil, uint16(reason))}
}

func NewCloseOKPacket(ack uint64) Packet { return Packet{Type: TypeSession, MsgID: CloseOK, Ack: ack} }

func NewPingPacket(id, ack uint64) Packet {
	return Packet{Type: TypeSession, MsgID: Ping, Ack: ack, Payload: binary.BigEndian.AppendUint64(nil, id)}
}

func NewPongPacket(id, ack uint64) Packet {
	return Packet{Type: TypeSession, MsgID: Pong, Ack: ack, Payload: binary.BigEndian.AppendUint64(nil, id)}
}

// Credentials 读取 OPEN_OK 下发或 RESUME 提交的会话标识和恢复令牌。
func (p Packet) Credentials() (session.ID, [32]byte) {
	b := p.Payload
	if p.MsgID == OpenOK {
		b = b[8:]
	}
	return session.ID(b[:16]), [32]byte(b[16:48])
}

// SendProgress 读取 RESUME 和 RESUME_OK 末尾的发送进度。
func (p Packet) SendProgress() (txAck, txTried uint64) {
	b := p.Payload[len(p.Payload)-16:]
	return binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[8:])
}

// Epoch 读取 OPEN_OK、RESUME_OK、READY 或 READY_OK 的绑定代次。
func (p Packet) Epoch() uint64 { return binary.BigEndian.Uint64(p.Payload) }

// Reason 读取 REJECT 或 CLOSE 的原因码。
func (p Packet) Reason() session.Reason { return session.Reason(binary.BigEndian.Uint16(p.Payload)) }

// PingID 读取 PING 或 PONG 的探测编号。
func (p Packet) PingID() uint64 { return binary.BigEndian.Uint64(p.Payload) }
