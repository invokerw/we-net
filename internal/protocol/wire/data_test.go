package wire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand"
	"sync"
	"testing"

	"github.com/invokerw/we-net/session"
)

const (
	hiVector  = "01000000000000000000002a00000000000000126869"
	lz4Vector = "01010000000000000000002b000000000000001202001f610100ffe8506161616161"
)

func mustCodec(t testing.TB, limit int, compression Compression) *DataCodec {
	t.Helper()
	c, err := NewDataCodec(limit, compression)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func vector(t testing.TB, src string) []byte {
	t.Helper()
	frame, err := hex.DecodeString(src)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

func decodeData(c *DataCodec, record []byte) (Packet, error) {
	p, err := DecodePacket(record)
	if err != nil {
		return Packet{}, err
	}
	return c.DecodeData(p)
}

func TestDesignVectors(t *testing.T) {
	c := mustCodec(t, DefaultMaxPlain, LZ4)
	for _, tt := range []struct {
		hex     string
		seq     uint64
		payload []byte
	}{
		{hiVector, 42, []byte("hi")},
		{lz4Vector, 43, bytes.Repeat([]byte{'a'}, 512)},
	} {
		frame := vector(t, tt.hex)
		msg, err := decodeData(c, frame)
		if err != nil || msg.Seq != tt.seq || msg.Ack != 18 || !bytes.Equal(msg.Payload, tt.payload) {
			t.Fatalf("decode seq %d: seq=%d ack=%d len=%d err=%v", tt.seq, msg.Seq, msg.Ack, len(msg.Payload), err)
		}
		packet, err := c.NewDataPacket(tt.seq, msg.Ack, msg.Payload)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := packet.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encoded[:HeaderSize], frame[:HeaderSize]) {
			t.Fatalf("header mismatch for seq %d: %x", tt.seq, encoded)
		}
		if tt.hex == hiVector && !bytes.Equal(encoded, frame) {
			t.Fatalf("uncompressed encoding = %x, want %x", encoded, frame)
		}
		decoded, err := decodeData(c, encoded)
		if err != nil || decoded.Flags != 0 || !bytes.Equal(decoded.Payload, tt.payload) {
			t.Fatalf("round trip failed for seq %d: %v", tt.seq, err)
		}
		packet, err = c.NewDataPacket(tt.seq, 99, msg.Payload)
		if err != nil {
			t.Fatal(err)
		}
		retry, err := packet.Encode()
		if err != nil {
			t.Fatal(err)
		}
		resent, err := decodeData(c, retry)
		if err != nil || resent.Seq != tt.seq || resent.Ack != 99 || !bytes.Equal(resent.Payload, tt.payload) {
			t.Fatal("re-encoded DATA changed the message or lost its new ACK", err)
		}
	}
}

func TestBidirectionalLimits(t *testing.T) {
	for _, compression := range []Compression{None, LZ4} {
		for _, limit := range []int{DefaultMaxPlain, 60 * 1024, MaxPlain} {
			sender := mustCodec(t, limit, compression)
			receiver := mustCodec(t, limit, compression)
			payload := bytes.Repeat([]byte{1}, limit)
			packet, err := sender.NewDataPacket(1, 7, payload)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := packet.Encode()
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeData(receiver, frame)
			if err != nil || !bytes.Equal(got.Payload, payload) {
				t.Fatalf("receive at limit %d = %v", limit, err)
			}
			payload = append(payload, 1)
			if _, err := sender.NewDataPacket(1, 0, payload); !errors.Is(err, session.ErrTooLarge) {
				t.Fatalf("send above peer limit %d = %v", limit, err)
			}
			smaller := mustCodec(t, limit-1, LZ4)
			if msg, err := decodeData(smaller, frame); !errors.Is(err, ErrInvalidFrame) || msg.Ack != 0 {
				t.Fatalf("receive above local limit %d = %v", limit-1, err)
			}
		}
	}
}

func TestDataBoundariesAndCompressionChoice(t *testing.T) {
	c := mustCodec(t, MaxPlain, LZ4)
	random := make([]byte, 1024)
	rand.New(rand.NewSource(42)).Read(random)
	// 开头连续 9 个零字节使数据块压缩到 510 字节，长度前缀正好占用省下的 2 字节。
	breakEven := bytes.Clone(random[:512])
	clear(breakEven[:9])
	oneByteSaved := bytes.Clone(breakEven)
	oneByteSaved[9] = 0
	for _, tt := range []struct {
		name        string
		payload     []byte
		compression Compression
		flag        byte
	}{
		{"empty", nil, LZ4, 0},
		{"below threshold", make([]byte, 511), LZ4, 0},
		{"at threshold", make([]byte, 512), LZ4, FlagCompressed},
		{"incompressible", random, LZ4, 0},
		{"break even with length prefix", breakEven, LZ4, 0},
		{"save one byte with length prefix", oneByteSaved, LZ4, FlagCompressed},
		{"maximum compressed payload", make([]byte, MaxPlain), LZ4, FlagCompressed},
		{"forbidden", make([]byte, 512), None, 0},
		{"wire maximum", make([]byte, MaxPlain), None, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := mustCodec(t, MaxPlain, tt.compression)
			data, err := c.NewDataPacket(1, 1, tt.payload)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := data.Encode()
			if err != nil {
				t.Fatal(err)
			}
			if frame[1] != tt.flag {
				t.Fatalf("frame flags = %d, want %d", frame[1], tt.flag)
			}
			if tt.name == "wire maximum" && len(frame)+gcmTagSize != 65535 {
				t.Fatalf("maximum encrypted record size = %d", len(frame)+gcmTagSize)
			}
			decoded, err := decodeData(c, frame)
			clear(frame)
			if err != nil || decoded.Flags != 0 || !bytes.Equal(decoded.Payload, tt.payload) {
				t.Fatalf("owned payload mismatch: %v", err)
			}
		})
	}
	if _, err := c.NewDataPacket(0, 0, nil); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("zero sequence = %v", err)
	}
}

func TestConcurrentLZ4RetainsPackets(t *testing.T) {
	c := mustCodec(t, DefaultMaxPlain, LZ4)
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Go(func() {
			var packets [8]Packet
			payload := func(i int) []byte {
				return bytes.Repeat([]byte{byte(worker), byte(i)}, 1024)
			}
			for i := range packets {
				packet, err := c.NewDataPacket(uint64(i+1), 0, payload(i))
				if err != nil || packet.Flags != FlagCompressed {
					t.Errorf("worker %d message %d: flags=%d err=%v", worker, i, packet.Flags, err)
					return
				}
				packets[i] = packet
			}
			// 后续调用 NewDataPacket 时可能已复用同一个编码器。
			for i, packet := range packets {
				frame, err := packet.Encode()
				if err != nil {
					t.Error(err)
					return
				}
				msg, err := decodeData(c, frame)
				if err != nil || !bytes.Equal(msg.Payload, payload(i)) {
					t.Errorf("worker %d message %d: retained payload mismatch, err=%v", worker, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestInvalidDataDoesNotExposeACK(t *testing.T) {
	c := mustCodec(t, MaxPlain, LZ4)
	raw, zipped := vector(t, hiVector), vector(t, lz4Vector)
	invalid := map[string][]byte{
		"short header": raw[:HeaderSize-1], "oversize record": append(bytes.Clone(raw), make([]byte, MaxPlain)...),
		"missing plain length": zipped[:HeaderSize+1], "empty block": zipped[:HeaderSize+2],
		"truncated block": zipped[:len(zipped)-1],
		"trailing bytes":  append(bytes.Clone(zipped), 0), "second block": append(bytes.Clone(zipped), zipped[HeaderSize+2:]...),
	}
	for name, patch := range map[string]func([]byte){
		"session packet": func(f []byte) { f[0] = byte(TypeSession) }, "reserved flag": func(f []byte) { f[1] |= 0x80 },
		"invalid compression flag": func(f []byte) { f[1] = 0x02 },
		"zero sequence":            func(f []byte) { clear(f[4:12]) },
		"short output":             func(f []byte) { binary.BigEndian.PutUint16(f[HeaderSize:HeaderSize+2], 513) },
		"long output":              func(f []byte) { binary.BigEndian.PutUint16(f[HeaderSize:HeaderSize+2], 511) },
	} {
		f := bytes.Clone(zipped)
		patch(f)
		invalid[name] = f
	}
	for name, frame := range invalid {
		t.Run(name, func(t *testing.T) {
			msg, err := decodeData(c, frame)
			if !errors.Is(err, ErrInvalidFrame) || msg.Ack != 0 || msg.Seq != 0 || msg.Payload != nil {
				t.Fatalf("rejected frame returned seq=%d ack=%d err=%v", msg.Seq, msg.Ack, err)
			}
		})
	}
	plain := mustCodec(t, MaxPlain, None)
	if msg, err := decodeData(plain, zipped); err == nil || msg.Ack != 0 {
		t.Fatal("accepted unnegotiated compression")
	}
}

func FuzzDecodeData(f *testing.F) {
	c := mustCodec(f, DefaultMaxPlain, LZ4)
	f.Add(vector(f, hiVector))
	f.Add(vector(f, lz4Vector))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, frame []byte) {
		msg, err := decodeData(c, frame)
		if err != nil {
			if msg.Ack != 0 || msg.Seq != 0 || msg.Payload != nil {
				t.Fatal("invalid frame exposed message or ACK")
			}
			return
		}
		if msg.Seq == 0 || len(msg.Payload) > DefaultMaxPlain {
			t.Fatal("accepted invalid DATA")
		}
	})
}
