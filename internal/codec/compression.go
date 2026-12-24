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

func normalizeCompressionConfig(config CompressionConfig) CompressionConfig {
	if config.MinBytes <= 0 {
		config.MinBytes = DefaultCompressionMinBytes
	}
	return config
}

func compressPayloadEnvelope(payload []byte) ([]byte, bool, error) {
	if len(payload) == 0 {
		return nil, false, nil
	}
	dst := make([]byte, lz4.CompressBlockBound(len(payload)))
	n, err := lz4.CompressBlock(payload, dst, nil)
	if err != nil {
		return nil, false, fmt.Errorf("lz4 compress payload: %w", err)
	}
	if n == 0 || n+compressedEnvelopeHeaderSize >= len(payload) {
		return nil, false, nil
	}

	envelope := make([]byte, compressedEnvelopeHeaderSize+n)
	binary.BigEndian.PutUint32(envelope[:compressedEnvelopeHeaderSize], uint32(len(payload)))
	copy(envelope[compressedEnvelopeHeaderSize:], dst[:n])
	return envelope, true, nil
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
