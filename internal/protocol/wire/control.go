package wire

import (
	"encoding/binary"

	"github.com/invokerw/we-net/session"
)

// Kind 是公共帧头中的类型编号，决定帧体的布局和允许的标志位。
type Kind byte

const (
	Open       Kind = 0x01
	OpenOK     Kind = 0x02
	Resume     Kind = 0x03
	ResumeOK   Kind = 0x04
	Ready      Kind = 0x05
	ReadyOK    Kind = 0x06
	Reject     Kind = 0x07
	Close      Kind = 0x0f
	Data       Kind = kindData
	ACK        Kind = 0x11
	Ping       Kind = 0x12
	Pong       Kind = 0x13
	ResumeDone Kind = 0x14
)
const (
	Gap            byte = 2
	maxControlBody      = 4096
)

// Control 按主机字节序保存一个控制帧的字段。
// 序列化时只写入 Kind 所指定的帧类型需要的字段。
type Control struct {
	Kind           Kind
	Flags          byte           // 控制帧通常为 0，ACK 还可携带旧版 Gap 标志
	Ack            uint64         // 累计确认序号，报告发帧方已连续接收入队的进度
	Epoch          uint64         // 服务端分配的绑定代次，首次为 1，每次预留恢复绑定时递增
	ReplayEnd      uint64         // 恢复时 READY 和 READY_OK 携带的补发截止序号，取预留时的 txTried
	SID            session.ID     // OPEN_OK 分配的逻辑会话标识，RESUME 时沿用
	Token          [32]byte       // OPEN_OK 下发、RESUME 时由客户端提交的恢复令牌
	TxAck, TxTried uint64         // 发帧方发出的消息中，已获确认和已尝试写出的最大序号
	Reason         session.Reason // REJECT 拒绝候选连接或 CLOSE 结束会话的原因
	PingID         uint64         // PING 的探测编号，PONG 原样回送
}

// valid 校验单帧内的字段约束。与当前会话状态、历史和绑定相关的检查由协议引擎完成。
func (f Control) valid() bool {
	switch f.Kind {
	case ACK:
		return f.Flags == 0 || f.Flags == Gap
	case Ready, ReadyOK:
		return f.Flags == 0 && (f.Epoch > 1 || (f.Epoch == 1 && f.ReplayEnd == 0))
	}
	if f.Flags != 0 {
		return false
	}
	switch f.Kind {
	case Open:
		return f.Ack == 0
	case OpenOK:
		return f.Ack == 0 && f.Epoch == 1
	case Resume:
		return f.TxAck <= f.TxTried
	case ResumeOK:
		return f.Epoch > 1 && f.TxAck <= f.TxTried
	case ResumeDone:
		return f.Epoch > 1
	case Reject:
		return f.Ack == 0 && f.Reason.Valid() && f.Reason != session.ReceiveQueueFull
	case Close:
		return f.Reason.Valid()
	case Ping, Pong:
		return true
	default:
		return false
	}
}

// AppendFrame 将完整控制帧按网络字节序追加到 dst。字段非法时保留原 dst。
func (f Control) AppendFrame(dst []byte) ([]byte, error) {
	if !f.valid() {
		return dst, ErrInvalidFrame
	}
	dst = appendHeader(dst, byte(f.Kind), f.Flags, 0, f.Ack)
	be := binary.BigEndian
	switch f.Kind {
	case OpenOK:
		dst = be.AppendUint64(dst, f.Epoch)
		dst = append(dst, f.SID[:]...)
		dst = append(dst, f.Token[:]...)
	case Resume:
		dst = append(dst, f.SID[:]...)
		dst = append(dst, f.Token[:]...)
		dst = be.AppendUint64(dst, f.TxAck)
		dst = be.AppendUint64(dst, f.TxTried)
	case ResumeOK:
		dst = be.AppendUint64(dst, f.Epoch)
		dst = be.AppendUint64(dst, f.TxAck)
		dst = be.AppendUint64(dst, f.TxTried)
	case Ready, ReadyOK:
		dst = be.AppendUint64(dst, f.Epoch)
		if f.Epoch > 1 {
			dst = be.AppendUint64(dst, f.ReplayEnd)
		}
	case ResumeDone:
		dst = be.AppendUint64(dst, f.Epoch)
	case Reject, Close:
		dst = be.AppendUint16(dst, uint16(f.Reason))
	case Ping, Pong:
		dst = be.AppendUint64(dst, f.PingID)
	}
	return dst, nil
}

func appendHeader(dst []byte, kind, flags byte, seq, ack uint64) []byte {
	dst = append(dst, kind, flags)
	dst = binary.BigEndian.AppendUint64(dst, seq)
	return binary.BigEndian.AppendUint64(dst, ack)
}

// DecodeControl 校验公共帧头、各类帧的精确长度和字段组合，失败时返回零值。
func DecodeControl(frame []byte) (Control, error) {
	be := binary.BigEndian
	if len(frame) < headerSize || len(frame) > headerSize+maxControlBody || be.Uint64(frame[2:10]) != 0 {
		return Control{}, ErrInvalidFrame
	}
	f := Control{Kind: Kind(frame[0]), Flags: frame[1], Ack: be.Uint64(frame[10:18])}
	b := frame[headerSize:]
	switch f.Kind {
	case OpenOK:
		if len(b) != 56 {
			return Control{}, ErrInvalidFrame
		}
		f.Epoch = be.Uint64(b)
		copy(f.SID[:], b[8:24])
		copy(f.Token[:], b[24:56])
	case Resume:
		if len(b) != 64 {
			return Control{}, ErrInvalidFrame
		}
		copy(f.SID[:], b[:16])
		copy(f.Token[:], b[16:48])
		f.TxAck = be.Uint64(b[48:56])
		f.TxTried = be.Uint64(b[56:64])
	case ResumeOK:
		if len(b) != 24 {
			return Control{}, ErrInvalidFrame
		}
		f.Epoch = be.Uint64(b)
		f.TxAck = be.Uint64(b[8:16])
		f.TxTried = be.Uint64(b[16:24])
	case Ready, ReadyOK, ResumeDone:
		if len(b) < 8 {
			return Control{}, ErrInvalidFrame
		}
		f.Epoch = be.Uint64(b)
		if f.Kind != ResumeDone && f.Epoch > 1 {
			if len(b) != 16 {
				return Control{}, ErrInvalidFrame
			}
			f.ReplayEnd = be.Uint64(b[8:])
		} else if len(b) != 8 {
			return Control{}, ErrInvalidFrame
		}
	case Reject, Close:
		if len(b) != 2 {
			return Control{}, ErrInvalidFrame
		}
		f.Reason = session.Reason(be.Uint16(b))
	case Open, ACK:
		if len(b) != 0 {
			return Control{}, ErrInvalidFrame
		}
	case Ping, Pong:
		if len(b) != 8 {
			return Control{}, ErrInvalidFrame
		}
		f.PingID = be.Uint64(b)
	default:
		return Control{}, ErrInvalidFrame
	}
	if !f.valid() {
		return Control{}, ErrInvalidFrame
	}
	return f, nil
}
