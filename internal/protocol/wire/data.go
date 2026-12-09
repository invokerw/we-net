// Package wire encodes and validates plaintext we-net protocol frames.
package wire

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/invokerw/we-net/session"
)

const (
	headerSize      = 22
	noiseTagSize    = 16
	MaxPlain        = 65535 - noiseTagSize - headerSize
	DefaultMaxPlain = 60 * 1024

	kindData             = 0x10
	compressed           = 0x01
	compressionThreshold = 512
)

type Compression uint8

const (
	None Compression = iota
	Deflate
)

var ErrInvalidFrame = errors.New("wire: invalid frame")

// DataCodec holds the parameters fixed for the lifetime of one logical session.
type DataCodec struct {
	localMaxPlain int
	peerMaxPlain  int
	compression   Compression
}

func NewDataCodec(localMaxPlain, peerMaxPlain int, compression Compression) (*DataCodec, error) {
	if localMaxPlain < 1 || localMaxPlain > MaxPlain || peerMaxPlain < 1 || peerMaxPlain > MaxPlain {
		return nil, errors.New("wire: maxPlain outside negotiated range")
	}
	if compression != None && compression != Deflate {
		return nil, errors.New("wire: unknown compression algorithm")
	}
	return &DataCodec{localMaxPlain: localMaxPlain, peerMaxPlain: peerMaxPlain, compression: compression}, nil
}

func (c *DataCodec) LocalMaxPlain() int { return c.localMaxPlain }
func (c *DataCodec) PeerMaxPlain() int  { return c.peerMaxPlain }

// DataBody is the immutable wire representation retained for retransmission.
type DataBody struct {
	msgID uint32
	flags byte
	body  []byte
}

// StoredBytes is the capacity retained by the send buffer for this body.
func (d DataBody) StoredBytes() int { return cap(d.body) }

// Prepare takes ownership of a send-buffer message on success. The raw path
// reuses its payload. The compressed path retains only the length and stream.
func (c *DataCodec) Prepare(msg session.Message) (DataBody, error) {
	if msg.ID == 0 {
		return DataBody{}, session.ErrInvalidMessage
	}
	if len(msg.Payload) > c.peerMaxPlain {
		return DataBody{}, session.ErrTooLarge
	}
	data := DataBody{msgID: msg.ID, body: msg.Payload}
	if c.compression == Deflate && !msg.NoCompress && len(msg.Payload) >= compressionThreshold {
		body, err := deflateBody(msg.Payload)
		if err != nil {
			return DataBody{}, err
		}
		if body != nil {
			data.flags, data.body = compressed, body
		}
	}
	return data, nil
}

// AppendFrame emits the retained body with the current ACK for this attempt.
func (d DataBody) AppendFrame(dst []byte, seq, ack uint64) ([]byte, error) {
	if seq == 0 || d.msgID == 0 {
		return dst, ErrInvalidFrame
	}
	dst = slices.Grow(dst, headerSize+len(d.body))
	dst = appendHeader(dst, kindData, d.flags, seq, ack, d.msgID)
	return append(dst, d.body...), nil
}

// Decode validates the entire decrypted DATA frame before returning its ACK.
// The returned payload belongs to the caller and is independent of frame.
func (c *DataCodec) Decode(frame []byte) (session.Received, uint64, error) {
	if len(frame) < headerSize || len(frame) > headerSize+MaxPlain || frame[0] != kindData {
		return session.Received{}, 0, ErrInvalidFrame
	}
	seq := binary.BigEndian.Uint64(frame[2:10])
	id := binary.BigEndian.Uint32(frame[18:22])
	if seq == 0 || id == 0 {
		return session.Received{}, 0, ErrInvalidFrame
	}

	body := frame[headerSize:]
	var payload []byte
	switch frame[1] {
	case 0:
		if len(body) > c.localMaxPlain {
			return session.Received{}, 0, ErrInvalidFrame
		}
		payload = make([]byte, len(body))
		copy(payload, body)
	case compressed:
		if c.compression != Deflate || len(body) < 2 {
			return session.Received{}, 0, ErrInvalidFrame
		}
		plainLen := int(binary.BigEndian.Uint16(body))
		if plainLen == 0 || plainLen > c.localMaxPlain {
			return session.Received{}, 0, ErrInvalidFrame
		}
		var err error
		payload, err = inflateBody(body[2:], plainLen)
		if err != nil {
			return session.Received{}, 0, err
		}
	default:
		return session.Received{}, 0, ErrInvalidFrame
	}
	return session.Received{Seq: seq, ID: id, Payload: payload}, binary.BigEndian.Uint64(frame[10:18]), nil
}
