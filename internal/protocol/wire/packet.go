// Package wire 负责编码和校验 we-net 的明文协议包。
package wire

import (
	"encoding/binary"
	"errors"
	"slices"
)

const (
	// HeaderSize 是 Type(1) + Flags(1) + MsgID(2) + Seq(8) + Ack(8)。记录边界由传输层提供。
	HeaderSize      = 20
	gcmTagSize      = 16
	MaxPlain        = 65535 - gcmTagSize - HeaderSize
	DefaultMaxPlain = 8 * 1024

	// FlagCompressed 只用于业务包，载荷为原长和一个 LZ4 块。
	FlagCompressed byte = 1 << 0
)

// PacketType 决定 MsgID 的含义和允许的标志位。
type PacketType byte

const (
	TypeApp     PacketType = 0x01
	TypeSession PacketType = 0x02
)

var ErrInvalidFrame = errors.New("wire: invalid frame")

// Packet 对应一条明文记录。读取专用字段前，先校验包并确认 Type 和 MsgID。
type Packet struct {
	Type    PacketType
	Flags   byte
	MsgID   uint16
	Seq     uint64 // 业务包从 1 开始，其他包为 0
	Ack     uint64 // 本端已连续接收入队的对向 DATA 序号
	Payload []byte
}

// Validate 校验单包格式。业务包的解压和协商上限由 DataCodec 检查。
func (p Packet) Validate() error {
	switch p.Type {
	case TypeApp:
		if p.Seq != 0 && p.Flags&^FlagCompressed == 0 && p.validAppPayload() {
			return nil
		}
	case TypeSession:
		if p.Seq == 0 && p.Flags == 0 && p.validSessionPayload() {
			return nil
		}
	}
	return ErrInvalidFrame
}

// Encode 将包编码为一条独立的明文记录。
func (p Packet) Encode() ([]byte, error) {
	return p.AppendTo(nil)
}

// AppendTo 将包追加到 dst，校验失败时保留原 dst。
func (p Packet) AppendTo(dst []byte) ([]byte, error) {
	if err := p.Validate(); err != nil {
		return dst, err
	}
	dst = slices.Grow(dst, HeaderSize+len(p.Payload))
	dst = append(dst, byte(p.Type), p.Flags)
	dst = binary.BigEndian.AppendUint16(dst, p.MsgID)
	dst = binary.BigEndian.AppendUint64(dst, p.Seq)
	dst = binary.BigEndian.AppendUint64(dst, p.Ack)
	return append(dst, p.Payload...), nil
}

// DecodePacket 解析一条完整的明文记录。Payload 引用原记录，失败时返回零值。
func DecodePacket(record []byte) (Packet, error) {
	if len(record) < HeaderSize {
		return Packet{}, ErrInvalidFrame
	}
	p := Packet{
		Type:  PacketType(record[0]),
		Flags: record[1],
		MsgID: binary.BigEndian.Uint16(record[2:4]),
		Seq:   binary.BigEndian.Uint64(record[4:12]),
		Ack:   binary.BigEndian.Uint64(record[12:20]),
	}
	if len(record) > HeaderSize {
		p.Payload = record[HeaderSize:len(record):len(record)]
	}
	if err := p.Validate(); err != nil {
		return Packet{}, err
	}
	return p, nil
}
