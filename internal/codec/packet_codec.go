package codec

import (
	"encoding/binary"
	"fmt"
	"io"

	pb "github.com/invokerw/we-net/proto"
)

// PacketCodec encodes and decodes packets at the wire boundary.
type PacketCodec struct {
	compression CompressionConfig
}

// NewPacketCodec creates a packet codec with sender-side compression settings.
func NewPacketCodec(compression CompressionConfig) *PacketCodec {
	return &PacketCodec{
		compression: normalizeCompressionConfig(compression),
	}
}

// Compression returns the normalized sender-side compression config.
func (c *PacketCodec) Compression() CompressionConfig {
	return c.compression
}

// EncodePacket encodes a logical packet into wire bytes.
func (c *PacketCodec) EncodePacket(p *Packet) ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, fmt.Errorf("invalid packet: %w", err)
	}
	if len(p.Payload) > MaxPayloadSize {
		return nil, fmt.Errorf("packet payload too large: %d > %d", len(p.Payload), MaxPayloadSize)
	}

	wirePacket := *p
	wirePacket.Flags &^= FlagCompressed

	if c.shouldCompress(&wirePacket) {
		envelope, ok, err := compressPayloadEnvelope(wirePacket.Payload)
		if err != nil {
			return nil, err
		}
		if ok && len(envelope) < len(wirePacket.Payload) {
			wirePacket.Payload = envelope
			wirePacket.Flags |= FlagCompressed
		}
	}

	return wirePacket.encode(), nil
}

// DecodePacket decodes wire bytes into a logical packet with raw payload.
func (c *PacketCodec) DecodePacket(data []byte) (*Packet, error) {
	packet, err := decodePacket(data)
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
	data, err := c.EncodePacket(p)
	if err != nil {
		return err
	}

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
}

func (c *PacketCodec) shouldCompress(p *Packet) bool {
	return c.compression.Enabled &&
		p.Type == pb.PacketType_PACKET_APP &&
		len(p.Payload) >= c.compression.MinBytes
}
