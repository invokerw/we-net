package wire

import (
	"encoding/binary"
	"runtime"

	"github.com/pierrec/lz4/v4"
)

type lz4Encoder struct {
	compressor lz4.Compressor
	block      [MaxPlain]byte
}

// A slot covers one active encode or decode. Encoders are allocated on demand
// and returned to the pool before releasing their slot, bounding retained memory.
var (
	codecSlots   = make(chan struct{}, min(runtime.GOMAXPROCS(0), 16))
	idleEncoders = make(chan *lz4Encoder, cap(codecSlots))
)

func compressLZ4(payload []byte) ([]byte, error) {
	codecSlots <- struct{}{}
	var enc *lz4Encoder
	select {
	case enc = <-idleEncoders:
	default:
		enc = new(lz4Encoder)
	}
	defer func() {
		idleEncoders <- enc
		<-codecSlots
	}()

	// Leave room for the two-byte length and save at least one byte over raw DATA.
	n, err := enc.compressor.CompressBlock(payload, enc.block[:len(payload)-3])
	if err == lz4.ErrInvalidSourceShortBuffer {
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
	codecSlots <- struct{}{}
	defer func() { <-codecSlots }()

	payload := make([]byte, plainLen)
	n, err := lz4.UncompressBlock(block, payload)
	if err != nil || n != plainLen {
		return nil, ErrInvalidFrame
	}
	return payload, nil
}
