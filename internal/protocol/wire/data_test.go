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
	hiVector  = "1000000000000000002a00000000000000126869"
	lz4Vector = "1001000000000000002b000000000000001202001f610100ffe8506161616161"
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
		msg, ack, err := c.Decode(frame)
		if err != nil || msg.Seq != tt.seq || ack != 18 || !bytes.Equal(msg.Payload, tt.payload) {
			t.Fatalf("decode seq %d: seq=%d ack=%d len=%d err=%v", tt.seq, msg.Seq, ack, len(msg.Payload), err)
		}
		body, err := c.EncodeBody(msg.Payload)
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
		body, err = c.EncodeBody(msg.Payload)
		if err != nil {
			t.Fatal(err)
		}
		retry, err := body.AppendFrame(nil, tt.seq, 99)
		if err != nil {
			t.Fatal(err)
		}
		resent, retryAck, err := c.Decode(retry)
		if err != nil || resent.Seq != tt.seq || retryAck != 99 || !bytes.Equal(resent.Payload, tt.payload) {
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
			body, err := sender.EncodeBody(payload)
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
			if _, err := sender.EncodeBody(payload); !errors.Is(err, session.ErrTooLarge) {
				t.Fatalf("send above peer limit %d = %v", limit, err)
			}
			smaller := mustCodec(t, limit-1, LZ4)
			if _, ack, err := smaller.Decode(frame); !errors.Is(err, ErrInvalidFrame) || ack != 0 {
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
		{"empty", nil, LZ4, uncompressed},
		{"below threshold", make([]byte, 511), LZ4, uncompressed},
		{"at threshold", make([]byte, 512), LZ4, compressed},
		{"incompressible", random, LZ4, uncompressed},
		{"break even with length prefix", breakEven, LZ4, uncompressed},
		{"save one byte with length prefix", oneByteSaved, LZ4, compressed},
		{"maximum compressed payload", make([]byte, MaxPlain), LZ4, compressed},
		{"forbidden", make([]byte, 512), None, uncompressed},
		{"wire maximum", make([]byte, MaxPlain), None, uncompressed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := mustCodec(t, MaxPlain, tt.compression)
			data, err := c.EncodeBody(tt.payload)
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
			if tt.name == "wire maximum" && len(frame)+gcmTagSize != 65535 {
				t.Fatalf("maximum encrypted record size = %d", len(frame)+gcmTagSize)
			}
			decoded, _, err := c.Decode(frame)
			clear(frame)
			if err != nil || !bytes.Equal(decoded.Payload, tt.payload) {
				t.Fatalf("owned payload mismatch: %v", err)
			}
		})
	}
	body, err := c.EncodeBody(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := body.AppendFrame(nil, 0, 0); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("zero sequence = %v", err)
	}
}

func TestConcurrentLZ4RetainsBodies(t *testing.T) {
	c := mustCodec(t, DefaultMaxPlain, LZ4)
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Go(func() {
			var bodies [8]DataBody
			payload := func(i int) []byte {
				return bytes.Repeat([]byte{byte(worker), byte(i)}, 1024)
			}
			for i := range bodies {
				body, err := c.EncodeBody(payload(i))
				if err != nil || body.flags != compressed {
					t.Errorf("worker %d message %d: flags=%d err=%v", worker, i, body.flags, err)
					return
				}
				bodies[i] = body
			}
			// 后续调用 EncodeBody 时可能已复用同一个编码器。
			for i, body := range bodies {
				frame, err := body.AppendFrame(nil, uint64(i+1), 0)
				if err != nil {
					t.Error(err)
					return
				}
				msg, _, err := c.Decode(frame)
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
		"short header": raw[:headerSize-1], "oversize record": append(bytes.Clone(raw), make([]byte, MaxPlain)...),
		"missing plain length": zipped[:headerSize+1], "empty block": zipped[:headerSize+2],
		"truncated block": zipped[:len(zipped)-1],
		"trailing bytes":  append(bytes.Clone(zipped), 0), "second block": append(bytes.Clone(zipped), zipped[headerSize+2:]...),
	}
	for name, patch := range map[string]func([]byte){
		"control frame": func(f []byte) { f[0] = byte(Ping) }, "reserved flag": func(f []byte) { f[1] |= 0x80 },
		"invalid compression flag": func(f []byte) { f[1] = 0x02 },
		"zero sequence":            func(f []byte) { clear(f[2:10]) },
		"short output":             func(f []byte) { binary.BigEndian.PutUint16(f[headerSize:headerSize+2], 513) },
		"long output":              func(f []byte) { binary.BigEndian.PutUint16(f[headerSize:headerSize+2], 511) },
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
	plain := mustCodec(t, MaxPlain, None)
	if _, ack, err := plain.Decode(zipped); err == nil || ack != 0 {
		t.Fatal("accepted unnegotiated compression")
	}
}

func FuzzDecodeData(f *testing.F) {
	c := mustCodec(f, DefaultMaxPlain, LZ4)
	f.Add(vector(f, hiVector))
	f.Add(vector(f, lz4Vector))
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
