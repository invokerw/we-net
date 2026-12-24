package secure

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"testing"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 测试向量由 Node.js 的 crypto 模块独立生成，见 testdata/generate.mjs。
type vector struct {
	Pinned, TestPrivateKey, Hello, Req, Ack, ClientKey, ServerKey, Frame string
	Up, Down                                                             []string
}

func fixture(t *testing.T) vector {
	t.Helper()
	return readVector(t, "testdata/handshake-v11.json")
}

func readVector(t *testing.T, path string) vector {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v vector
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type script struct {
	reads, writes [][]byte
	closed        bool
	writeErr      error
}

func (s *script) ReadRecord(ctx context.Context) ([]byte, error) {
	if s.closed {
		return nil, net.ErrClosed
	}
	if len(s.reads) == 0 {
		return nil, io.EOF
	}
	b := s.reads[0]
	s.reads = s.reads[1:]
	return b, ctx.Err()
}

func (s *script) WriteRecord(_ context.Context, b []byte) error {
	if s.closed {
		return net.ErrClosed
	}
	s.writes = append(s.writes, bytes.Clone(b))
	return s.writeErr
}

func (s *script) Close() error { s.closed = true; return nil }

func vectorSide(t *testing.T, v vector, client bool) (*Conn, *script) {
	t.Helper()
	s := new(script)
	c, err := newConn(s, unhex(t, v.ServerKey), client)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func TestInterop(t *testing.T) {
	v := fixture(t)
	serverHelloRecord := unhex(t, v.Hello)
	keyRequestRecord := unhex(t, v.Req)
	keyAckRecord := unhex(t, v.Ack)
	offer, public, err := (&ClientPolicy{Pinned: unhex(t, v.Pinned)}).acceptHello(serverHelloRecord)
	if err != nil || offer != (Hello{Encrypted: true, Compression: 1, MaxPlain: 8192, GraceMS: 120000}) {
		t.Fatal(offer, err)
	}
	priv, err := x509.ParsePKCS8PrivateKey(unhex(t, v.TestPrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	key := priv.(*rsa.PrivateKey)
	if !key.PublicKey.Equal(public) {
		t.Fatal("unexpected exchange key")
	}
	clientKey, err := unwrapClientKey(key, serverHelloRecord, keyRequestRecord)
	if err != nil || !bytes.Equal(clientKey, unhex(t, v.ClientKey)) {
		t.Fatal("KEY_REQ", err)
	}
	serverKey, err := unwrapServerKey(clientKey, serverHelloRecord, keyRequestRecord, keyAckRecord)
	if err != nil || !bytes.Equal(serverKey, unhex(t, v.ServerKey)) {
		t.Fatal("KEY_ACK", err)
	}
	frame := unhex(t, v.Frame)
	packet, err := wire.DecodePacket(frame)
	if err != nil || packet.Type != wire.TypeApp || packet.MsgID != wire.Data || packet.Seq != 42 || packet.Ack != 18 || string(packet.Payload) != "hi" {
		t.Fatal("DATA vector", packet, err)
	}
	for _, client := range []bool{true, false} {
		c, s := vectorSide(t, v, client)
		tx, rx := v.Up, v.Down
		if !client {
			tx, rx = rx, tx
		}
		// 跨过旧版协议的换钥边界，并覆盖计数器高 32 位非零的情况。
		for j, i := range []uint64{0, 1, 1<<20 - 1, 1 << 20, 1 << 32} {
			c.tx.counter, c.rx.counter = i, i
			if err := c.WriteRecord(t.Context(), frame); err != nil || !bytes.Equal(s.writes[j], unhex(t, tx[j])) {
				t.Fatalf("client=%t write %d: %v", client, i, err)
			}
			s.reads = append(s.reads, unhex(t, rx[j]))
			if got, err := c.ReadRecord(t.Context()); err != nil || !bytes.Equal(got, frame) {
				t.Fatalf("client=%t read %d: %v", client, i, err)
			}
		}
	}
}

func TestHelloPacketLimit(t *testing.T) {
	if !(Hello{MaxPlain: wire.MaxPlain}).valid() || (Hello{MaxPlain: wire.MaxPlain + 1}).valid() {
		t.Fatalf("HELLO limit differs from wire.MaxPlain %d", wire.MaxPlain)
	}
}

func TestTerminalRecordFailures(t *testing.T) {
	v := fixture(t)
	for _, name := range []string{"modified", "reflected", "skipped", "replayed", "short", "write failure", "counter limit", "read counter limit"} {
		t.Run(name, func(t *testing.T) {
			c, s := vectorSide(t, v, true)
			var err error
			var want error = ErrAuthentication
			switch name {
			case "write failure":
				s.writeErr = context.Canceled
				want = context.Canceled
				err = c.WriteRecord(t.Context(), []byte{1})
				if c.tx.counter != 1 {
					t.Fatal("missing consumed nonce")
				}
			case "counter limit":
				c.tx.counter = math.MaxUint64
				want = ErrRekey
				err = c.WriteRecord(t.Context(), []byte{1})
			case "read counter limit":
				c.rx.counter = math.MaxUint64
				want = ErrRekey
				_, err = c.ReadRecord(t.Context())
			default:
				b := unhex(t, v.Down[0])
				switch name {
				case "modified":
					b[0] ^= 1
				case "reflected":
					b = unhex(t, v.Up[0])
				case "skipped":
					b = unhex(t, v.Down[1])
				case "short":
					b = b[:1]
				case "replayed":
					s.reads = append(s.reads, bytes.Clone(b))
					if _, err := c.ReadRecord(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				s.reads = append(s.reads, b)
				var p []byte
				p, err = c.ReadRecord(t.Context())
				if p != nil {
					t.Fatal("unauthenticated plaintext returned")
				}
			}
			if !errors.Is(err, want) || !s.closed {
				t.Fatalf("terminal error = %v, closed=%t", err, s.closed)
			}
			if err := c.WriteRecord(t.Context(), []byte{1}); !errors.Is(err, net.ErrClosed) {
				t.Fatal("binding survived failure")
			}
		})
	}
}

func TestToken(t *testing.T) {
	a, da := NewToken()
	b, _ := NewToken()
	if !da.Matches(a) || da.Matches(b) || bytes.Equal(da[:], a[:]) {
		t.Fatal("token digest validation")
	}
}

func TestRejectLegacyBeforeKeyExchange(t *testing.T) {
	for _, file := range []string{"testdata/handshake-v4.json", "testdata/handshake-v5.json", "testdata/handshake-v6.json", "testdata/handshake-v7.json", "testdata/handshake-v8.json", "testdata/handshake-v9.json", "testdata/handshake-v10.json"} {
		v := readVector(t, file)
		s := &script{reads: [][]byte{unhex(t, v.Hello)}}
		policy := ClientPolicy{Pinned: unhex(t, v.Pinned)}
		if _, _, err := policy.Handshake(t.Context(), s); !errors.Is(err, session.ProtocolError) || len(s.writes) != 0 {
			t.Fatal(file, "legacy SERVER_HELLO", err, len(s.writes))
		}
	}
}

func TestHandshakeRejectsInvalidInput(t *testing.T) {
	v := fixture(t)
	serverHelloRecord := unhex(t, v.Hello)
	keyRequestRecord := unhex(t, v.Req)
	keyAckRecord := unhex(t, v.Ack)
	var policy ClientPolicy
	for _, i := range []int{0, 2, 3, 4, 5, 6, 8, 12, 14, 46, 100, 470, 502, len(serverHelloRecord) - 1} {
		b := bytes.Clone(serverHelloRecord)
		b[i] ^= 1
		if _, _, err := policy.acceptHello(b); err == nil {
			t.Fatalf("accepted changed hello byte %d", i)
		}
	}
	for _, invalidHello := range [][]byte{
		nil,
		serverHelloRecord[:50],
		serverHelloRecord[:len(serverHelloRecord)-1],
		append(bytes.Clone(serverHelloRecord), 0),
	} {
		if _, _, err := policy.acceptHello(invalidHello); !errors.Is(err, session.ProtocolError) {
			t.Fatal("invalid hello length", err)
		}
	}
	plain, _, err := encodeHello(Hello{MaxPlain: 1, Compression: 0}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, value := range map[int]byte{2: 4, 4: 2, 5: 2, 6: 2, 9: 0, 46: 1, 49: 1} {
		b := bytes.Clone(plain)
		b[i] = value
		if _, _, err := policy.acceptHello(b); !errors.Is(err, session.ProtocolError) {
			t.Fatal("invalid plaintext field", i, err)
		}
	}
	for _, i := range []int{3, 4, 16, 47} {
		modifiedAck := bytes.Clone(keyAckRecord)
		modifiedAck[i] ^= 1
		if _, err := unwrapServerKey(unhex(t, v.ClientKey), serverHelloRecord, keyRequestRecord, modifiedAck); err == nil {
			t.Fatal("changed ACK", i)
		}
	}
	// 即使 ClientKey 相同，KEY_ACK 也会校验本次握手的内容。
	modifiedReq := bytes.Clone(keyRequestRecord)
	modifiedReq[headerSize] ^= 1
	if _, err := unwrapServerKey(unhex(t, v.ClientKey), serverHelloRecord, modifiedReq, keyAckRecord); !errors.Is(err, session.EncryptionMismatch) {
		t.Fatal("KEY_ACK accepted a different KEY_REQ", err)
	}
	// 另一次握手中的有效 KEY_ACK 不能用于完成本次请求。
	s := &script{reads: [][]byte{serverHelloRecord, keyAckRecord}}
	if _, _, err := policy.Handshake(t.Context(), s); !errors.Is(err, session.EncryptionMismatch) || len(s.writes) != 1 {
		t.Fatal("replayed KEY_ACK", err)
	}
	s.reads = [][]byte{plain}
	if _, _, err := policy.Handshake(t.Context(), s); !errors.Is(err, session.EncryptionMismatch) || len(s.writes) != 1 {
		t.Fatal("downgraded after KEY_REQ", err)
	}
}

func TestRotationAndReplay(t *testing.T) {
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewKeyPool(signer, 1)
	if err != nil {
		t.Fatal(err)
	}
	offer := Hello{MaxPlain: 1, Compression: 0, Encrypted: true}
	serverHelloRecord, selected, err := encodeHello(offer, pool)
	if err != nil {
		t.Fatal(err)
	}
	_, public, err := (&ClientPolicy{Pinned: pub}).acceptHello(serverHelloRecord)
	if err != nil {
		t.Fatal(err)
	}
	wrap := func(n int) []byte {
		wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, public, make([]byte, n), digest(serverHelloRecord))
		if err != nil {
			t.Fatal(err)
		}
		return append(header(keyReq), wrapped...)
	}
	keyRequestRecord := wrap(16)
	if err := pool.Rotate(); err != nil {
		t.Fatal(err)
	}
	next, fresh, err := encodeHello(offer, pool)
	if err != nil || fresh.PublicKey.Equal(public) {
		t.Fatal("pool did not rotate", err)
	}
	if _, err := unwrapClientKey(selected, serverHelloRecord, keyRequestRecord); err != nil {
		t.Fatal("lost in-flight exchange", err)
	}
	if _, err := unwrapClientKey(selected, next, keyRequestRecord); !errors.Is(err, session.EncryptionMismatch) {
		t.Fatal("replayed KEY_REQ across hellos", err)
	}
	for _, bad := range [][]byte{wrap(15), wrap(17), keyRequestRecord[1:], append(bytes.Clone(keyRequestRecord), 0)} {
		if _, err := unwrapClientKey(selected, serverHelloRecord, bad); err == nil {
			t.Fatal("invalid KEY_REQ")
		}
	}
	s := &script{reads: [][]byte{keyRequestRecord}}
	if _, err := Server(t.Context(), s, pool, offer); !errors.Is(err, session.EncryptionMismatch) || len(s.writes) != 1 {
		t.Fatal("unexpected response to rejected KEY_REQ", err)
	}
}

func TestKCPStart(t *testing.T) {
	s := new(script)
	if err := WriteStart(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	b := s.writes[0]
	if len(b) != 576 || !bytes.Equal(b[:4], []byte{'W', 'N', 11, 4}) || !bytes.Equal(b[4:], make([]byte, 572)) {
		t.Fatal("invalid START")
	}
	for _, i := range []int{0, 2, 3, 4, 575} {
		s.reads = [][]byte{bytes.Clone(b)}
		s.reads[0][i] ^= 1
		if err := ReadStart(t.Context(), s); !errors.Is(err, session.ProtocolError) {
			t.Fatal(i, err)
		}
	}
}

func TestLostKeyAckDoesNotPermitPlaintextRetry(t *testing.T) {
	v := fixture(t)
	var policy ClientPolicy
	first := &script{reads: [][]byte{unhex(t, v.Hello)}}
	if _, _, err := policy.Handshake(t.Context(), first); !errors.Is(err, io.EOF) || len(first.writes) != 1 {
		t.Fatal("missing KEY_ACK", err)
	}
	plain, _, err := encodeHello(Hello{MaxPlain: 1, Compression: 0}, nil)
	if err != nil {
		t.Fatal(err)
	}
	retry := &script{reads: [][]byte{plain}}
	if _, _, err := policy.Handshake(t.Context(), retry); !errors.Is(err, session.EncryptionMismatch) || len(retry.writes) != 0 {
		t.Fatal("downgrade on retry", err)
	}
}

func TestRejectLegacyHandshakeRecords(t *testing.T) {
	for _, file := range []string{"testdata/handshake-v5.json", "testdata/handshake-v6.json", "testdata/handshake-v7.json", "testdata/handshake-v8.json", "testdata/handshake-v9.json", "testdata/handshake-v10.json"} {
		v := readVector(t, file)
		serverHelloRecord := unhex(t, v.Hello)
		keyRequestRecord := unhex(t, v.Req)
		keyAckRecord := unhex(t, v.Ack)
		priv, err := x509.ParsePKCS8PrivateKey(unhex(t, v.TestPrivateKey))
		if err != nil {
			t.Fatal(err)
		}
		_, err = unwrapClientKey(priv.(*rsa.PrivateKey), serverHelloRecord, keyRequestRecord)
		if !errors.Is(err, session.ProtocolError) {
			t.Fatal(file, "KEY_REQ", err)
		}
		_, err = unwrapServerKey(unhex(t, v.ClientKey), serverHelloRecord, keyRequestRecord, keyAckRecord)
		if !errors.Is(err, session.ProtocolError) {
			t.Fatal(file, "KEY_ACK", err)
		}
		legacy := bytes.Clone(startRecord)
		legacy[2] = serverHelloRecord[2]
		if err := ReadStart(t.Context(), &script{reads: [][]byte{legacy}}); !errors.Is(err, session.ProtocolError) {
			t.Fatal(file, "START", err)
		}
	}
}
