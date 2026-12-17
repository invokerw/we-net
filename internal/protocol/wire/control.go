package wire

import (
	"encoding/binary"

	"github.com/invokerw/we-net/session"
)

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

// Control carries the fields of one control frame, in host byte order. Only the
// fields specified for Kind are serialized.
type Control struct {
	Kind           Kind
	Flags          byte
	Ack            uint64
	Epoch          uint64
	ReplayEnd      uint64 // frozen first-write boundary in resumed READY / READY_OK
	SID            session.ID
	Token          [32]byte
	TxAck, TxTried uint64
	Reason         session.Reason
	PingID         uint64
}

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
