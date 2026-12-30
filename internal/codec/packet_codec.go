package codec

import (
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	pb "github.com/invokerw/we-net/proto"
)

// PacketCodec encodes and decodes packets at the wire boundary.
type PacketCodec struct {
	compression CompressionConfig
}

// NewPacketCodec creates a packet codec with sender-side compression settings.
func NewPacketCodec(compression CompressionConfig) *PacketCodec {
	if compression.MinBytes <= 0 {
		compression.MinBytes = DefaultCompressionMinBytes
	}
	return &PacketCodec{compression: compression}
}

// EncodePacket 返回归调用方所有的帧，握手等需要保留原始字节的场景使用此接口。
func (c *PacketCodec) EncodePacket(p *Packet) ([]byte, error) {
	wire, err := c.prepare(p)
	if err != nil {
		return nil, err
	}
	return wire.encode(), nil
}

// 按整帧大小分档，常用载荷额外预留帧头。池中保存切片指针，避免归还时装箱分配。
var framePools = [...]struct {
	size int
	pool sync.Pool
}{
	{size: HeaderSize + 256},
	{size: HeaderSize + 1024},
	{size: HeaderSize + 4096},
	{size: HeaderSize + 8192},
}

// WithEncodedPacket 在 write 返回前独占帧。write 必须同步消费，不能保留帧的引用。
func (c *PacketCodec) WithEncodedPacket(p *Packet, write func([]byte) error) error {
	wire, err := c.prepare(p)
	if err != nil {
		return err
	}
	n := HeaderSize + len(wire.Payload)
	pool, buf := borrowFrame(n)
	if pool == nil {
		return write(wire.encode())
	}
	defer pool.Put(buf)
	frame := (*buf)[:n:n]
	wire.encodeTo(frame)
	return write(frame)
}

func borrowFrame(n int) (*sync.Pool, *[]byte) {
	for i := range framePools {
		bucket := &framePools[i]
		if n > bucket.size {
			continue
		}
		buf, _ := bucket.pool.Get().(*[]byte)
		if buf == nil {
			data := make([]byte, bucket.size)
			buf = &data
		}
		return &bucket.pool, buf
	}
	return nil, nil
}

func (c *PacketCodec) prepare(p *Packet) (Packet, error) {
	if err := p.Validate(); err != nil {
		return Packet{}, fmt.Errorf("invalid packet: %w", err)
	}
	if len(p.Payload) > MaxPayloadSize {
		return Packet{}, fmt.Errorf("packet payload too large: %d > %d", len(p.Payload), MaxPayloadSize)
	}

	wirePacket := *p
	wirePacket.Flags &^= FlagCompressed

	if c.compression.Enabled && p.Type == pb.PacketType_PACKET_APP && len(p.Payload) >= c.compression.MinBytes {
		envelope, err := compressPayloadEnvelope(p.Payload)
		if err != nil {
			return Packet{}, err
		}
		if envelope != nil {
			wirePacket.Payload = envelope
			wirePacket.Flags |= FlagCompressed
		}
	}

	return wirePacket, nil
}

// DecodePacket decodes wire bytes into a logical packet with raw payload.
func (c *PacketCodec) DecodePacket(data []byte) (*Packet, error) {
	packet, err := DecodeFrame(data)
	if err != nil {
		return nil, err
	}
	if packet.Flags&FlagCompressed == 0 {
		return packet, nil
	}
	payload, err := decompressPayloadEnvelope(packet.Payload, MaxPayloadSize)
	if err != nil {
		return nil, fmt.Errorf("decode compressed packet payload: %w", err)
	}
	packet.Payload = payload
	return packet, nil
}

// ReadPacket reads a full packet from r and returns a logical packet with raw payload.
func (c *PacketCodec) ReadPacket(r io.Reader) (*Packet, error) {
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(r, lenBuf); err != nil {
		return nil, fmt.Errorf("read packet length: %w", err)
	}

	length := binary.BigEndian.Uint32(lenBuf)
	if length < HeaderSize-4 || length > MaxPacketSize {
		return nil, fmt.Errorf("invalid packet length: %d", length)
	}

	data := make([]byte, 4+length)
	copy(data[0:4], lenBuf)
	if _, err := io.ReadFull(r, data[4:]); err != nil {
		return nil, fmt.Errorf("read packet body (length=%d): %w", length, err)
	}

	return c.DecodePacket(data)
}

// WritePacket writes a logical packet to w.
func (c *PacketCodec) WritePacket(w io.Writer, p *Packet) error {
	return c.WithEncodedPacket(p, func(data []byte) error {
		written := 0
		for written < len(data) {
			n, err := w.Write(data[written:])
			written += n
			if err != nil {
				return fmt.Errorf("write packet (type=%v, msgID=%d, written=%d/%d): %w", p.Type, p.MsgID, written, len(data), err)
			}
			if n <= 0 || written > len(data) {
				return fmt.Errorf("write packet (type=%v, msgID=%d): %w", p.Type, p.MsgID, io.ErrShortWrite)
			}
		}

		return nil
	})
}
