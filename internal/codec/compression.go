package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/pierrec/lz4/v4"
)

const compressedEnvelopeHeaderSize = 4

// CompressionConfig controls sender-side packet payload compression.
type CompressionConfig struct {
	Enabled  bool
	MinBytes int
}

const DefaultCompressionMinBytes = 1024

// 压缩后连同长度字段仍小于原文时才返回封装，否则沿用原文。
func compressPayloadEnvelope(payload []byte) ([]byte, error) {
	envelope := make([]byte, compressedEnvelopeHeaderSize+lz4.CompressBlockBound(len(payload)))
	n, err := lz4.CompressBlock(payload, envelope[compressedEnvelopeHeaderSize:], nil)
	if err != nil {
		return nil, fmt.Errorf("lz4 compress payload: %w", err)
	}
	if n == 0 || n+compressedEnvelopeHeaderSize >= len(payload) {
		return nil, nil
	}
	binary.BigEndian.PutUint32(envelope, uint32(len(payload)))
	return envelope[:compressedEnvelopeHeaderSize+n], nil
}

func decompressPayloadEnvelope(envelope []byte, maxPayloadSize int) ([]byte, error) {
	if len(envelope) < compressedEnvelopeHeaderSize {
		return nil, fmt.Errorf("compressed payload envelope too short: %d < %d", len(envelope), compressedEnvelopeHeaderSize)
	}

	rawLen := binary.BigEndian.Uint32(envelope[:compressedEnvelopeHeaderSize])
	if rawLen == 0 || rawLen > uint32(maxPayloadSize) {
		return nil, fmt.Errorf("invalid raw length %d (max %d)", rawLen, maxPayloadSize)
	}

	payload := make([]byte, int(rawLen))
	n, err := lz4.UncompressBlock(envelope[compressedEnvelopeHeaderSize:], payload)
	if err != nil {
		return nil, fmt.Errorf("lz4 decompress payload: %w", err)
	}
	if n != int(rawLen) {
		return nil, fmt.Errorf("lz4 decompressed length mismatch: got %d want %d", n, rawLen)
	}
	return payload, nil
}
