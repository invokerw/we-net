package wire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand"
	"testing"

	"github.com/invokerw/we-net/session"
)

const (
	hiVector      = "1000000000000000002a00000000000000126869"
	deflateVector = "1001000000000000002b000000000000001202004b4c1c0523190000"
)

func mustCodec(t testing.TB, local, peer int, compression Compression) *DataCodec {
	t.Helper()
	c, err := NewDataCodec(local, peer, compression)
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

func TestDesignVectors(t *testing.T) {
	c := mustCodec(t, DefaultMaxPlain, DefaultMaxPlain, Deflate)
	for _, tt := range []struct {
		hex     string
		seq     uint64
		payload []byte
	}{
		{hiVector, 42, []byte("hi")},
		{deflateVector, 43, bytes.Repeat([]byte{'a'}, 512)},
	} {
		frame := vector(t, tt.hex)
		msg, ack, err := c.Decode(frame)
		if err != nil || msg.Seq != tt.seq || ack != 18 || !bytes.Equal(msg.Payload, tt.payload) {
			t.Fatalf("decode seq %d: seq=%d ack=%d len=%d err=%v", tt.seq, msg.Seq, ack, len(msg.Payload), err)
		}
		body, err := c.Prepare(msg.Payload)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := body.AppendFrame(nil, tt.seq, ack)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encoded[:headerSize], frame[:headerSize]) {
			t.Fatalf("header mismatch for seq %d: %x", tt.seq, encoded)
		}
		if tt.hex == hiVector && !bytes.Equal(encoded, frame) {
			t.Fatalf("uncompressed encoding = %x, want %x", encoded, frame)
		}
		decoded, _, err := c.Decode(encoded)
		if err != nil || !bytes.Equal(decoded.Payload, tt.payload) {
			t.Fatalf("round trip failed for seq %d: %v", tt.seq, err)
		}
		retry, err := body.AppendFrame(nil, tt.seq, 99)
		if err != nil || !bytes.Equal(retry[headerSize:], encoded[headerSize:]) || binary.BigEndian.Uint64(retry[10:18]) != 99 {
			t.Fatal("retransmission changed the retained body or lost its new ACK")
		}
	}
}

func TestDirectionalLimits(t *testing.T) {
	for _, compression := range []Compression{None, Deflate} {
		for _, limits := range [][2]int{{60 * 1024, 8 * 1024}, {8 * 1024, 60 * 1024}} {
			local, limit := limits[0], limits[1]
			sender := mustCodec(t, local, limit, compression)
			receiver := mustCodec(t, limit, local, compression)
			payload := bytes.Repeat([]byte{1}, limit)
			body, err := sender.Prepare(payload)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := body.AppendFrame(nil, 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := receiver.Decode(frame)
			if err != nil || !bytes.Equal(got.Payload, payload) {
				t.Fatalf("receive at limit %d = %v", limit, err)
			}
			payload = append(payload, 1)
			if _, err := sender.Prepare(payload); !errors.Is(err, session.ErrTooLarge) {
				t.Fatalf("send above peer limit %d = %v", limit, err)
			}
			smaller := mustCodec(t, limit-1, MaxPlain, Deflate)
			if _, ack, err := smaller.Decode(frame); !errors.Is(err, ErrInvalidFrame) || ack != 0 {
				t.Fatalf("receive above local limit %d = %v", limit-1, err)
			}
		}
	}
}

func TestDataBoundariesAndCompressionChoice(t *testing.T) {
	c := mustCodec(t, MaxPlain, MaxPlain, Deflate)
	random := make([]byte, 1024)
	rand.New(rand.NewSource(42)).Read(random)
	for _, tt := range []struct {
		name        string
		payload     []byte
		compression Compression
		flag        byte
	}{
		{"empty", nil, Deflate, 0},
		{"below threshold", make([]byte, 511), Deflate, 0},
		{"at threshold", make([]byte, 512), Deflate, compressed},
		{"incompressible", random, Deflate, 0},
		{"forbidden", make([]byte, 512), None, 0},
		{"wire maximum", make([]byte, MaxPlain), None, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := mustCodec(t, MaxPlain, MaxPlain, tt.compression)
			data, err := c.Prepare(tt.payload)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := data.AppendFrame(nil, 1, 1)
			if err != nil {
				t.Fatal(err)
			}
			if frame[1] != tt.flag {
				t.Fatalf("frame flags = %d, want %d", frame[1], tt.flag)
			}
			if tt.name == "wire maximum" && len(frame)+noiseTagSize != 65535 {
				t.Fatalf("maximum encrypted record size = %d", len(frame)+noiseTagSize)
			}
			decoded, _, err := c.Decode(frame)
			clear(frame)
			if err != nil || !bytes.Equal(decoded.Payload, tt.payload) {
				t.Fatalf("owned payload mismatch: %v", err)
			}
		})
	}
	body, err := c.Prepare(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := body.AppendFrame(nil, 0, 0); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("zero sequence = %v", err)
	}
}

func TestInvalidDataDoesNotExposeACK(t *testing.T) {
	c := mustCodec(t, MaxPlain, MaxPlain, Deflate)
	raw, zipped := vector(t, hiVector), vector(t, deflateVector)
	invalid := map[string][]byte{
		"short header": raw[:headerSize-1], "oversize record": append(bytes.Clone(raw), make([]byte, MaxPlain)...),
		"missing plain length": zipped[:headerSize+1], "truncated stream": zipped[:len(zipped)-1],
		"trailing bytes": append(bytes.Clone(zipped), 0), "second stream": append(bytes.Clone(zipped), zipped[headerSize+2:]...),
	}
	for name, patch := range map[string]func([]byte){
		"control frame": func(f []byte) { f[0] = 0x11 }, "reserved flag": func(f []byte) { f[1] |= 0x80 },
		"zero sequence": func(f []byte) { clear(f[2:10]) },
		"short output":  func(f []byte) { binary.BigEndian.PutUint16(f[headerSize:headerSize+2], 513) },
		"long output":   func(f []byte) { binary.BigEndian.PutUint16(f[headerSize:headerSize+2], 511) },
	} {
		f := bytes.Clone(zipped)
		patch(f)
		invalid[name] = f
	}
	for name, frame := range invalid {
		t.Run(name, func(t *testing.T) {
			msg, ack, err := c.Decode(frame)
			if !errors.Is(err, ErrInvalidFrame) || ack != 0 || msg.Seq != 0 || msg.Payload != nil {
				t.Fatalf("rejected frame returned seq=%d ack=%d err=%v", msg.Seq, ack, err)
			}
		})
	}
	plain := mustCodec(t, MaxPlain, MaxPlain, None)
	if _, ack, err := plain.Decode(zipped); err == nil || ack != 0 {
		t.Fatal("accepted unnegotiated compression")
	}
}

func FuzzDecodeData(f *testing.F) {
	c := mustCodec(f, DefaultMaxPlain, DefaultMaxPlain, Deflate)
	f.Add(vector(f, hiVector))
	f.Add(vector(f, deflateVector))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, frame []byte) {
		msg, ack, err := c.Decode(frame)
		if err != nil {
			if ack != 0 || msg.Seq != 0 || msg.Payload != nil {
				t.Fatal("invalid frame exposed message or ACK")
			}
			return
		}
		if msg.Seq == 0 || len(msg.Payload) > DefaultMaxPlain {
			t.Fatal("accepted invalid DATA")
		}
	})
}
