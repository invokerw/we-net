package wire

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/pierrec/lz4/v4"
)

type lz4Encoder struct {
	compressor lz4.Compressor
	block      [MaxPlain]byte
}

var lz4EncoderPool = sync.Pool{
	New: func() any { return new(lz4Encoder) },
}

func compressLZ4(payload []byte) ([]byte, error) {
	enc := lz4EncoderPool.Get().(*lz4Encoder)
	defer lz4EncoderPool.Put(enc)

	// 压缩后的协议格式需要额外携带 2 字节的原始长度，要保证压缩后至少节省 1 字节 所以是 -3
	n, err := enc.compressor.CompressBlock(payload, enc.block[:len(payload)-3])
	if errors.Is(err, lz4.ErrInvalidSourceShortBuffer) {
		return nil, nil
	}
	if err != nil || n == 0 {
		return nil, err
	}
	body := make([]byte, 2+n)
	binary.BigEndian.PutUint16(body, uint16(len(payload)))
	copy(body[2:], enc.block[:n])
	return body, nil
}

func decompressLZ4(block []byte, plainLen int) ([]byte, error) {
	payload := make([]byte, plainLen)
	n, err := lz4.UncompressBlock(block, payload)
	if err != nil || n != plainLen {
		return nil, ErrInvalidFrame
	}
	return payload, nil
}
