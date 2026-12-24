package wire

import (
	"encoding/binary"
	"errors"

	"github.com/invokerw/we-net/session"
)

// Data 是 Session.Send 发送原始业务载荷时使用的 MsgID。
const Data uint16 = 0

const compressionThreshold = 512

// NewAppPacket 构造未压缩的业务包，Payload 引用调用方的载荷。
func NewAppPacket(seq, ack uint64, msgID uint16, payload []byte) Packet {
	return Packet{Type: TypeApp, MsgID: msgID, Seq: seq, Ack: ack, Payload: payload}
}

func (p Packet) validAppPayload() bool {
	if len(p.Payload) > MaxPlain {
		return false
	}
	if p.Flags&FlagCompressed == 0 {
		return true
	}
	if len(p.Payload) <= 2 {
		return false
	}
	n := binary.BigEndian.Uint16(p.Payload)
	return n > 0 && n <= MaxPlain
}

// Compression 指定会话允许的 DATA 压缩算法，每条消息是否压缩由编码器决定。
type Compression uint8

const (
	None Compression = iota
	LZ4
)

// DataCodec 保存编解码参数，这些参数在整个逻辑会话期间保持不变。
type DataCodec struct {
	maxPlain    int
	compression Compression
}

// NewDataCodec 校验双向共用的载荷上限和压缩算法。maxPlain 按压缩前的字节数计算。
func NewDataCodec(maxPlain int, compression Compression) (*DataCodec, error) {
	if maxPlain < 1 || maxPlain > MaxPlain {
		return nil, errors.New("wire: maxPlain outside protocol range")
	}
	if compression != None && compression != LZ4 {
		return nil, errors.New("wire: unknown compression algorithm")
	}
	return &DataCodec{maxPlain: maxPlain, compression: compression}, nil
}

func (c *DataCodec) MaxPlain() int { return c.maxPlain }

// NewDataPacket 按本次写入的参数构造 DATA。未压缩时引用原载荷，调用方须保持其内容不变直到编码完成。
func (c *DataCodec) NewDataPacket(seq, ack uint64, payload []byte) (Packet, error) {
	if seq == 0 {
		return Packet{}, ErrInvalidFrame
	}
	if len(payload) > c.maxPlain {
		return Packet{}, session.ErrTooLarge
	}
	p := NewAppPacket(seq, ack, Data, payload)
	if c.compression == LZ4 && len(payload) >= compressionThreshold {
		body, err := compressLZ4(payload)
		if err != nil {
			return Packet{}, err
		}
		if body != nil {
			p.Flags, p.Payload = FlagCompressed, body
		}
	}
	return p, nil
}

// DecodeData 按会话参数还原 DATA。成功时载荷由接收方独占，失败时不返回序号或 ACK。
func (c *DataCodec) DecodeData(p Packet) (Packet, error) {
	if p.Type != TypeApp || p.Validate() != nil {
		return Packet{}, ErrInvalidFrame
	}
	body := p.Payload
	if p.Flags&FlagCompressed == 0 {
		if len(body) > c.maxPlain {
			return Packet{}, ErrInvalidFrame
		}
		p.Payload = make([]byte, len(body))
		copy(p.Payload, body)
		return p, nil
	}
	plainLen := int(binary.BigEndian.Uint16(body))
	if c.compression != LZ4 || plainLen > c.maxPlain {
		return Packet{}, ErrInvalidFrame
	}
	payload, err := decompressLZ4(body[2:], plainLen)
	if err != nil {
		return Packet{}, err
	}
	p.Flags, p.Payload = 0, payload
	return p, nil
}
