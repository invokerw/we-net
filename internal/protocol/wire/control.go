package wire

import (
	"bytes"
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
	Paused         byte = 4
	MaxCredential       = 2048
	maxControlBody      = 4096
)

type CompressionMask uint8

const (
	AllowNone CompressionMask = 1 << None
	AllowLZ4  CompressionMask = 1 << LZ4
)

// OfferedCompression lists the algorithms this endpoint accepts in OPEN.
func OfferedCompression(enabled bool) CompressionMask {
	if enabled {
		return AllowNone | AllowLZ4
	}
	return AllowNone
}

func (m CompressionMask) valid() bool { return m == AllowNone || m == AllowNone|AllowLZ4 }

func (m CompressionMask) supports(c Compression) bool { return c <= LZ4 && m&(1<<c) != 0 }

// SelectCompression chooses an algorithm both endpoints advertised in OPEN.
func SelectCompression(client, server CompressionMask) (Compression, error) {
	if !client.valid() || !server.valid() {
		return None, ErrInvalidFrame
	}
	if (client & server).supports(LZ4) {
		return LZ4, nil
	}
	return None, nil
}

// Control carries the fields of one control frame, in host byte order. Only the
// fields specified for Kind are serialized. DecodeControl owns its credential bytes.
type Control struct {
	Kind           Kind
	Flags          byte
	Ack            uint64
	Epoch          uint64
	ReplayEnd      uint64 // frozen outbound tail in resumed READY / READY_OK
	SID            session.ID
	Token          [32]byte
	Mask           CompressionMask
	Compression    Compression
	MaxPlain       uint32
	GraceMS        uint32
	TxAck, TxTried uint64
	Credential     []byte
	Reason         session.Reason
	PingID         uint64
}

func (f Control) valid() bool {
	switch f.Kind {
	case ACK:
		return f.Flags == 0 || f.Flags == Gap || f.Flags == Paused
	case Ready, ReadyOK:
		return (f.Flags == 0 || f.Flags == Paused) && (f.Epoch > 1 || (f.Epoch == 1 && f.ReplayEnd == 0))
	}
	if f.Flags != 0 {
		return false
	}
	switch f.Kind {
	case Open:
		return f.Ack == 0 && f.Mask.valid() && validMax(f.MaxPlain) && len(f.Credential) <= MaxCredential
	case OpenOK:
		return f.Ack == 0 && f.Epoch != 0 && f.Compression <= LZ4 && validMax(f.MaxPlain)
	case Resume:
		return len(f.Credential) <= MaxCredential && f.TxAck <= f.TxTried
	case ResumeOK:
		return f.Epoch > 1 && f.TxAck <= f.TxTried
	case ResumeDone:
		return f.Epoch > 1
	case Reject:
		return f.Ack == 0 && f.Reason.Valid()
	case Close:
		return f.Reason.Valid()
	case Ping, Pong:
		return true
	default:
		return false
	}
}

func validMax(n uint32) bool { return n >= 1 && n <= MaxPlain }

func appendCredential(dst, b []byte) []byte {
	return append(binary.BigEndian.AppendUint16(dst, uint16(len(b))), b...)
}

func (f Control) AppendFrame(dst []byte) ([]byte, error) {
	if !f.valid() {
		return dst, ErrInvalidFrame
	}
	dst = appendHeader(dst, byte(f.Kind), f.Flags, 0, f.Ack)
	be := binary.BigEndian
	switch f.Kind {
	case Open:
		dst = append(dst, byte(f.Mask))
		dst = be.AppendUint32(dst, f.MaxPlain)
		dst = appendCredential(dst, f.Credential)
	case OpenOK:
		dst = be.AppendUint64(dst, f.Epoch)
		dst = append(dst, f.SID[:]...)
		dst = append(dst, f.Token[:]...)
		dst = append(dst, byte(f.Compression))
		dst = be.AppendUint32(dst, f.MaxPlain)
		dst = be.AppendUint32(dst, f.GraceMS)
	case Resume:
		dst = append(dst, f.SID[:]...)
		dst = append(dst, f.Token[:]...)
		dst = be.AppendUint64(dst, f.TxAck)
		dst = be.AppendUint64(dst, f.TxTried)
		dst = appendCredential(dst, f.Credential)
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

func credential(b []byte) ([]byte, bool) {
	if len(b) < 2 || len(b)-2 > MaxCredential || int(binary.BigEndian.Uint16(b)) != len(b)-2 {
		return nil, false
	}
	if len(b) == 2 {
		return nil, true
	}
	return bytes.Clone(b[2:]), true
}

func DecodeControl(frame []byte) (Control, error) {
	be := binary.BigEndian
	if len(frame) < headerSize || len(frame) > headerSize+maxControlBody || be.Uint64(frame[2:10]) != 0 {
		return Control{}, ErrInvalidFrame
	}
	f := Control{Kind: Kind(frame[0]), Flags: frame[1], Ack: be.Uint64(frame[10:18])}
	b := frame[headerSize:]
	switch f.Kind {
	case Open:
		if len(b) < 7 {
			return Control{}, ErrInvalidFrame
		}
		f.Mask = CompressionMask(b[0])
		f.MaxPlain = be.Uint32(b[1:5])
		var ok bool
		f.Credential, ok = credential(b[5:])
		if !ok {
			return Control{}, ErrInvalidFrame
		}
	case OpenOK:
		if len(b) != 65 {
			return Control{}, ErrInvalidFrame
		}
		f.Epoch = be.Uint64(b)
		copy(f.SID[:], b[8:24])
		copy(f.Token[:], b[24:56])
		f.Compression = Compression(b[56])
		f.MaxPlain = be.Uint32(b[57:61])
		f.GraceMS = be.Uint32(b[61:65])
	case Resume:
		if len(b) < 66 {
			return Control{}, ErrInvalidFrame
		}
		copy(f.SID[:], b[:16])
		copy(f.Token[:], b[16:48])
		f.TxAck = be.Uint64(b[48:56])
		f.TxTried = be.Uint64(b[56:64])
		var ok bool
		f.Credential, ok = credential(b[64:])
		if !ok {
			return Control{}, ErrInvalidFrame
		}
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
	case ACK:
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

// NegotiatedData checks the server selection against OPEN and fixes the two
// directional limits. The resulting codec is reused on resumed bindings.
func NegotiatedData(open, ok Control, initiator bool) (*DataCodec, error) {
	if open.Kind != Open || ok.Kind != OpenOK || !open.valid() || !ok.valid() || !open.Mask.supports(ok.Compression) {
		return nil, ErrInvalidFrame
	}
	local, peer := int(open.MaxPlain), int(ok.MaxPlain)
	if !initiator {
		local, peer = peer, local
	}
	return NewDataCodec(local, peer, ok.Compression)
}
