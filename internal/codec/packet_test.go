package codec

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"testing"
	"testing/iotest"

	pb "github.com/invokerw/we-net/proto"
	"google.golang.org/protobuf/proto"
)

func TestDesignVectors(t *testing.T) {
	c := NewPacketCodec(CompressionConfig{})
	var all bytes.Buffer
	vectors := []struct {
		p    *Packet
		msg  proto.Message
		want string
	}{
		{NewAppPacket(1, 0, 1, []byte("\x0a\x017\x12\x06game-1")), nil, "000000170000000100000000000000010a0137120667616d652d31"},
		{NewAppPacket(43, 103, 11, nil), nil, "0000000c0000002b000000670000000b"},
		{NewHandshakePacket(pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, nil), &pb.ServerHello{
			Compression: pb.CompressionType_COMPRESSION_LZ4, MaxPlainBytes: 8192,
			HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000, ReconnectTimeoutMs: 300000,
		}, "0000001b000000000000000004000001100118804028e80730882738e0a712"},
		{NewSessionPacket(pb.SessionMsgId_SESSION_RESUME_ACK, nil), &pb.SessionResumeAck{
			Success: true, ServerReceived: 42,
		}, "000000100000000000000000030000030801182a"},
		{NewSessionPacket(pb.SessionMsgId_SESSION_RESUME_ACK, nil), &pb.SessionResumeAck{
			Success: true,
		}, "0000000e0000000000000000030000030801"},
		{NewSessionPacket(pb.SessionMsgId_SESSION_RESUME_ACK, nil), &pb.SessionResumeAck{
			Reason: "RESUME_BUSY",
		}, "00000019000000000000000003000003120b524553554d455f42555359"},
	}
	for _, v := range vectors {
		if v.msg != nil {
			payload, err := proto.Marshal(v.msg)
			if err != nil {
				t.Fatal(err)
			}
			v.p.Payload = payload
		}
		out := &shortWriter{n: 2}
		if err := c.WritePacket(out, v.p); err != nil || hex.EncodeToString(out.Bytes()) != v.want {
			t.Fatalf("%x, %v", out.Bytes(), err)
		}
		all.Write(out.Bytes())
	}
	r := iotest.OneByteReader(&all)
	for _, v := range vectors {
		p, err := c.ReadPacket(r)
		if err != nil || p.Seq != v.p.Seq || p.Ack != v.p.Ack || p.Type != v.p.Type || p.MsgID != v.p.MsgID || !bytes.Equal(p.Payload, v.p.Payload) {
			t.Fatal(p, err)
		}
	}
	if err := c.WritePacket(&shortWriter{}, NewAckPacket(1)); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
}

func TestHandshakeHeaders(t *testing.T) {
	c := NewPacketCodec(CompressionConfig{Enabled: true})
	for _, id := range []pb.HandshakeMsgId{pb.HandshakeMsgId_HANDSHAKE_START, pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, pb.HandshakeMsgId_HANDSHAKE_KEY_REQ, pb.HandshakeMsgId_HANDSHAKE_KEY_ACK} {
		frame, err := c.EncodePacket(NewHandshakePacket(id, make([]byte, DefaultCompressionMinBytes)))
		if err != nil {
			t.Fatal(err)
		}
		p, err := c.DecodePacket(frame)
		if err != nil || p.Type != pb.PacketType_PACKET_HANDSHAKE || p.MsgID != uint16(id) || p.Flags != 0 {
			t.Fatal(p, err)
		}
	}
	for _, p := range []Packet{{Seq: 1}, {Ack: 1}, {Flags: FlagCompressed}, {MsgID: 4}} {
		p.Type = pb.PacketType_PACKET_HANDSHAKE
		if _, err := c.DecodePacket(p.encode()); err == nil {
			t.Fatal("accepted invalid handshake header", p)
		}
	}
}

type shortWriter struct {
	bytes.Buffer
	n int
}

func (w *shortWriter) Write(p []byte) (int, error) { return w.Buffer.Write(p[:min(len(p), w.n)]) }

func TestBoundaries(t *testing.T) {
	c := NewPacketCodec(CompressionConfig{})
	ack := NewAckPacket(1)
	ack.Payload = []byte{0}
	if _, err := c.DecodePacket(ack.encode()); err == nil {
		t.Fatal("accepted nonempty ACK")
	}
	for _, n := range []uint32{11, 65537, 0xffffffff} {
		_, err := c.ReadPacket(bytes.NewReader(binary.BigEndian.AppendUint32(nil, n)))
		if err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("read body of invalid frame %d", n)
		}
	}
	for _, n := range []int{0, MaxPayloadSize, MaxPayloadSize + 1} {
		wire, err := c.EncodePacket(NewAppPacket(1, 0, 0, make([]byte, n)))
		if n > MaxPayloadSize {
			if err == nil {
				t.Fatal("accepted oversized packet")
			}
			continue
		}
		p, err := c.ReadPacket(bytes.NewReader(wire))
		if err != nil || len(p.Payload) != n {
			t.Fatal(n, err)
		}
		if _, err := c.DecodePacket(append(wire, 0)); err == nil {
			t.Fatal("accepted trailing byte")
		}
	}
	for _, p := range []*Packet{
		nil, {Type: 5}, {Seq: 1, Flags: 2}, NewAppPacket(0, 0, 1, nil),
		{Type: pb.PacketType_PACKET_ACK, MsgID: 1}, {Type: pb.PacketType_PACKET_ACK, Flags: 1},
		{Type: pb.PacketType_PACKET_ACK, Payload: []byte{0}}, {Type: pb.PacketType_PACKET_SESSION, Seq: 1},
	} {
		if _, err := c.EncodePacket(p); err == nil {
			t.Fatal("invalid header", p)
		}
	}
}

func TestWithEncodedPacket(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		c := NewPacketCodec(CompressionConfig{Enabled: compressed})
		for _, size := range []int{0, 256, 257, 1024, 1025, 4096, 4097, 8192, 8193, MaxPayloadSize} {
			p := NewAppPacket(7, 3, 88, bytes.Repeat([]byte{42}, size))
			want, err := c.EncodePacket(p)
			if err != nil {
				t.Fatal(err)
			}
			err = c.WithEncodedPacket(p, func(frame []byte) error {
				if cap(frame) != len(frame) || !bytes.Equal(frame, want) {
					t.Fatalf("wrong frame for %d bytes, compression=%t", size, compressed)
				}
				return io.ErrClosedPipe
			})
			if err != io.ErrClosedPipe || p.Flags != 0 {
				t.Fatal("lost write error or changed logical packet", err, p.Flags)
			}
		}
	}
	if err := NewPacketCodec(CompressionConfig{}).WithEncodedPacket(nil, func([]byte) error {
		t.Fatal("invalid frame written")
		return nil
	}); err == nil {
		t.Fatal("missing validation error")
	}
}

func TestCompression(t *testing.T) {
	writer := NewPacketCodec(CompressionConfig{Enabled: true})
	reader := NewPacketCodec(CompressionConfig{})
	raw := bytes.Repeat([]byte("hello"), 300)
	original := NewAppPacket(1, 0, 65535, raw)
	frame, err := writer.EncodePacket(original)
	if err != nil || frame[13] != FlagCompressed || original.Flags != 0 || len(frame) >= len(raw) {
		t.Fatal(err)
	}
	p, err := reader.DecodePacket(frame)
	if err != nil || p.MsgID != original.MsgID || !bytes.Equal(p.Payload, raw) {
		t.Fatal(err)
	}
	for _, size := range []uint32{0, 10, MaxPayloadSize + 1} {
		binary.BigEndian.PutUint32(frame[HeaderSize:], size)
		if _, err := reader.DecodePacket(frame); err == nil {
			t.Fatal("accepted invalid raw size", size)
		}
	}
	bad := NewAppPacket(1, 0, 0, []byte{0, 0, 0, 5, 0xff})
	bad.Flags = FlagCompressed
	if _, err := reader.DecodePacket(bad.encode()); err == nil {
		t.Fatal("bad block")
	}
	if _, err := writer.EncodePacket(NewAppPacket(1, 0, 0, make([]byte, MaxPayloadSize+1))); err == nil {
		t.Fatal("oversize before compression")
	}
}

func FuzzPacket(f *testing.F) {
	c := NewPacketCodec(CompressionConfig{})
	f.Add(NewAppPacket(1, 0, 11, nil).encode())
	f.Add(NewAppPacket(2, 1, 65535, []byte{0xff, 0}).encode())
	f.Add(NewAckPacket(2).encode())
	f.Fuzz(func(t *testing.T, wire []byte) {
		p, err := c.DecodePacket(wire)
		if err != nil {
			return
		}
		tmp, err := c.EncodePacket(p)
		if err != nil {
			t.Fatal(err)
		}
		q, err := c.DecodePacket(tmp)
		if err != nil || q.Type != p.Type || q.MsgID != p.MsgID || !bytes.Equal(q.Payload, p.Payload) {
			t.Fatal(err)
		}
	})
}

func FuzzDecodeData(f *testing.F) {
	f.Add([]byte{0, 0, 0, 4, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > MaxPayloadSize {
			return
		}
		raw, err := decompressPayloadEnvelope(data, MaxPayloadSize)
		if err == nil && len(raw) > MaxPayloadSize {
			t.Fatal(len(raw))
		}
	})
}
