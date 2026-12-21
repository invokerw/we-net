// Package wire 负责编码和校验 we-net 的明文协议帧。
package wire

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/invokerw/we-net/session"
)

const (
	headerSize      = 18
	gcmTagSize      = 16
	MaxPlain        = 65535 - gcmTagSize - headerSize
	DefaultMaxPlain = 8 * 1024

	kindData             = 0x10
	uncompressed         = 0x00
	compressed           = 0x01
	compressionThreshold = 512
)

// Compression 指定会话允许的 DATA 压缩算法，每条消息是否压缩由编码器决定。
type Compression uint8

const (
	None Compression = iota
	LZ4
)

var ErrInvalidFrame = errors.New("wire: invalid frame")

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

// DataBody 保存编码后不可变的 DATA 帧体，供重传时复用。
type DataBody struct {
	flags byte
	body  []byte
}

// StoredBytes 返回发送缓冲区为该帧体保留的容量，单位为字节。
func (d DataBody) StoredBytes() int { return cap(d.body) }

// EncodeBody 成功后接管发送缓冲区中的消息。未压缩时复用原始载荷，
// 压缩后只保留原始长度和 LZ4 数据块。
func (c *DataCodec) EncodeBody(payload []byte) (DataBody, error) {
	if len(payload) > c.maxPlain {
		return DataBody{}, session.ErrTooLarge
	}
	data := DataBody{flags: uncompressed, body: payload}
	if c.compression == LZ4 && len(payload) >= compressionThreshold {
		body, err := compressLZ4(payload)
		if err != nil {
			return DataBody{}, err
		}
		if body != nil {
			data.flags, data.body = compressed, body
		}
	}
	return data, nil
}

// AppendFrame 将保留的帧体与本次发送时的 ACK 组装成帧，追加到 dst。
func (d DataBody) AppendFrame(dst []byte, seq, ack uint64) ([]byte, error) {
	if seq == 0 {
		return dst, ErrInvalidFrame
	}
	dst = slices.Grow(dst, headerSize+len(d.body))
	dst = appendHeader(dst, kindData, d.flags, seq, ack)
	return append(dst, d.body...), nil
}

// Received 保存从 DATA 帧解码得到的消息序号和业务载荷。
type Received struct {
	Seq     uint64
	Payload []byte
}

// Decode 校验解密后的完整 DATA 帧，通过后才返回其中的 ACK。
// 返回的载荷归调用方所有，与 frame 不共享存储空间。
func (c *DataCodec) Decode(frame []byte) (Received, uint64, error) {
	if len(frame) < headerSize || len(frame) > headerSize+MaxPlain || frame[0] != kindData {
		return Received{}, 0, ErrInvalidFrame
	}
	seq := binary.BigEndian.Uint64(frame[2:10])
	if seq == 0 {
		return Received{}, 0, ErrInvalidFrame
	}

	body := frame[headerSize:]
	var payload []byte
	switch frame[1] {
	case uncompressed:
		if len(body) > c.maxPlain {
			return Received{}, 0, ErrInvalidFrame
		}
		payload = make([]byte, len(body))
		copy(payload, body)
	case compressed:
		if c.compression != LZ4 || len(body) < 2 {
			return Received{}, 0, ErrInvalidFrame
		}
		plainLen := int(binary.BigEndian.Uint16(body))
		if plainLen == 0 || plainLen > c.maxPlain {
			return Received{}, 0, ErrInvalidFrame
		}
		var err error
		payload, err = decompressLZ4(body[2:], plainLen)
		if err != nil {
			return Received{}, 0, err
		}
	default:
		return Received{}, 0, ErrInvalidFrame
	}
	return Received{Seq: seq, Payload: payload}, binary.BigEndian.Uint64(frame[10:18]), nil
}
