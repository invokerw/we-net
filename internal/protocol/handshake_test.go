package protocol

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"math"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol/secure"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

type handshakeLink struct {
	in, out [][]byte
}

func (l *handshakeLink) ReadRecord(context.Context) ([]byte, error) {
	if len(l.in) == 0 {
		return nil, io.EOF
	}
	p := l.in[0]
	l.in = l.in[1:]
	return p, nil
}

func (l *handshakeLink) WriteRecord(_ context.Context, p []byte) error {
	l.out = append(l.out, bytes.Clone(p))
	return nil
}
func (*handshakeLink) Close() error { return nil }

func handshakeFrame(t *testing.T, id pb.HandshakeMsgId, msg proto.Message) []byte {
	t.Helper()
	frame, err := encodeControl(codec.NewHandshakePacket(id, nil), msg)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

func TestKCPStart(t *testing.T) {
	ctx := t.Context()
	client := new(handshakeLink)
	if _, _, err := ClientHandshake(ctx, client, transport.SchemeKCP, nil); !errors.Is(err, io.EOF) || len(client.out) != 1 || len(client.out[0]) != 576 {
		t.Fatal("client must send a padded START before reading", err)
	}
	start := client.out[0]
	// padding 是字段 1，长度 557 的 varint 编码为 ad 04。
	want := append([]byte{0x0a, 0xad, 0x04}, make([]byte, 557)...)
	if !bytes.Equal(start[codec.HeaderSize:], want) {
		t.Fatal("START must contain only 557 zero bytes of padding")
	}
	server := &handshakeLink{in: client.out}
	hello := &pb.ServerHello{MaxPlainBytes: MaxPlain, HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000}
	if _, err := ServerHandshake(ctx, server, transport.SchemeKCP, nil, hello); err != nil || len(server.out) != 1 || len(server.out[0]) > len(start) {
		t.Fatal("expected one bounded response", err)
	}
	badPadding := bytes.Clone(start)
	badPadding[len(start)-1] = 1
	empty := handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_START, &pb.HandshakeStart{})
	short := handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_START, &pb.HandshakeStart{Padding: make([]byte, 556)})
	long := handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_START, &pb.HandshakeStart{Padding: make([]byte, 558)})
	for _, bad := range [][]byte{badPadding, empty, short, long, server.out[0]} {
		l := &handshakeLink{in: [][]byte{bad}}
		if _, err := ServerHandshake(ctx, l, transport.SchemeKCP, nil, hello); !errors.Is(err, session.ProtocolError) || len(l.out) != 0 {
			t.Fatal("responded to invalid START", err)
		}
	}
}

func TestEncryptedHandshake(t *testing.T) {
	pinned, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	key, err := secure.NewServerKey(private)
	if err != nil {
		t.Fatal(err)
	}
	// 客户端在换钥前直接发送 AUTH。服务端只允许发出 Hello，不能把连接交给认证流程。
	auth, err := encodeControl(codec.NewSessionPacket(pb.SessionMsgId_SESSION_AUTH, nil), &pb.SessionAuth{})
	if err != nil {
		t.Fatal(err)
	}
	server := &handshakeLink{in: [][]byte{auth}}
	// 所有时间参数都使用最长的 varint，含换钥材料的完整帧也必须小于等于 START。
	params := &pb.ServerHello{
		MaxPlainBytes: MaxEncrypted, Compression: pb.CompressionType_COMPRESSION_LZ4,
		HeartbeatIntervalMs: math.MaxUint32 - 2, HeartbeatTimeoutMs: math.MaxUint32, ReconnectTimeoutMs: math.MaxUint32,
	}
	if _, err := ServerHandshake(t.Context(), server, transport.SchemeTCP, key, params); !errors.Is(err, session.ProtocolError) || len(server.out) != 1 {
		t.Fatal("expected only SERVER_HELLO before key exchange", err)
	}
	signed := new(pb.ServerHello)
	hello, err := readHandshake(t.Context(), &handshakeLink{in: server.out}, pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, signed)
	if err != nil || signed.KeyExchange == nil || !proto.Equal(signed, params) || len(hello) > maxHandshakeSize {
		t.Fatal("bad encrypted SERVER_HELLO", err)
	}
	otherKey, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		pin    ed25519.PublicKey
		change func(*pb.ServerHello)
		want   error
	}{
		{"unknown compression", pinned, func(h *pb.ServerHello) { h.Compression = 7 }, session.ProtocolError},
		{"unknown encryption", pinned, func(h *pb.ServerHello) { h.Encryption = 7 }, session.ProtocolError},
		{"zero limit", pinned, func(h *pb.ServerHello) { h.MaxPlainBytes = 0 }, session.ProtocolError},
		{"encrypted limit", pinned, func(h *pb.ServerHello) { h.MaxPlainBytes++ }, session.ProtocolError},
		{"zero interval", pinned, func(h *pb.ServerHello) { h.HeartbeatIntervalMs = 0 }, session.ProtocolError},
		{"short timeout", pinned, func(h *pb.ServerHello) { h.HeartbeatTimeoutMs = h.HeartbeatIntervalMs }, session.ProtocolError},
		{"unexpected key", nil, func(h *pb.ServerHello) { h.Encryption = 0 }, session.ProtocolError},
		{"missing key", pinned, func(h *pb.ServerHello) { h.KeyExchange = nil }, session.ProtocolError},
		{"bad random", pinned, func(h *pb.ServerHello) { h.KeyExchange.ServerRandom = nil }, session.ProtocolError},
		{"downgrade", pinned, func(h *pb.ServerHello) { h.Encryption, h.KeyExchange = 0, nil }, session.EncryptionMismatch},
		{"no pin", nil, nil, session.EncryptionMismatch},
		{"wrong pin", otherKey, nil, session.EncryptionMismatch},
		{"modified limit", pinned, func(h *pb.ServerHello) { h.MaxPlainBytes-- }, session.EncryptionMismatch},
		{"modified compression", pinned, func(h *pb.ServerHello) { h.Compression = 0 }, session.EncryptionMismatch},
		{"modified interval", pinned, func(h *pb.ServerHello) { h.HeartbeatIntervalMs-- }, session.EncryptionMismatch},
		{"modified timeout", pinned, func(h *pb.ServerHello) { h.HeartbeatTimeoutMs-- }, session.EncryptionMismatch},
		{"modified reconnect", pinned, func(h *pb.ServerHello) { h.ReconnectTimeoutMs = 0 }, session.EncryptionMismatch},
		{"modified random", pinned, func(h *pb.ServerHello) { h.KeyExchange.ServerRandom[0] ^= 1 }, session.EncryptionMismatch},
		{"modified public key", pinned, func(h *pb.ServerHello) { h.KeyExchange.PublicKeyDer[0] ^= 1 }, session.EncryptionMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := proto.Clone(signed).(*pb.ServerHello)
			if tc.change != nil {
				tc.change(h)
			}
			l := &handshakeLink{in: [][]byte{handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, h)}}
			if _, _, err := ClientHandshake(t.Context(), l, transport.SchemeTCP, tc.pin); !errors.Is(err, tc.want) || len(l.out) != 0 {
				t.Fatalf("err=%v, writes=%d", err, len(l.out))
			}
		})
	}
	// 合法 Hello 也只允许紧跟 KEY_ACK，错误方向和损坏的密文都不能完成握手。
	badAck := handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_KEY_ACK, &pb.KeyAck{Nonce: make([]byte, 12), WrappedServerKey: make([]byte, 32)})
	for _, tc := range []struct {
		frame []byte
		want  error
	}{{hello, session.ProtocolError}, {badAck, session.EncryptionMismatch}} {
		l := &handshakeLink{in: [][]byte{hello, tc.frame}}
		if _, _, err := ClientHandshake(t.Context(), l, transport.SchemeTCP, pinned); !errors.Is(err, tc.want) || len(l.out) != 1 {
			t.Fatalf("err=%v, writes=%d", err, len(l.out))
		}
	}
	t.Run("bind original frames", func(t *testing.T) {
		x, err := secure.StartClient(signed, hello, pinned)
		if err != nil {
			t.Fatal(err)
		}
		request := handshakeFrame(t, pb.HandshakeMsgId_HANDSHAKE_KEY_REQ, x.Request)
		// 仅消息体相同不够，OAEP 标签和 GCM 认证数据都应绑定完整帧。
		if _, _, err := key.Accept(server, hello[codec.HeaderSize:], request, x.Request); !errors.Is(err, session.EncryptionMismatch) {
			t.Fatal("KEY_REQ accepted a different Hello frame", err)
		}
		_, ack, err := key.Accept(server, hello, request, x.Request)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := x.Finish(new(handshakeLink), request[codec.HeaderSize:], ack); !errors.Is(err, session.EncryptionMismatch) {
			t.Fatal("KEY_ACK accepted a different request frame", err)
		}
	})
}
