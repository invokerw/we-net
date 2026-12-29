package protocol

import (
	"bytes"
	"context"
	"crypto/ed25519"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol/secure"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// KCP 由客户端首写触发接入。服务端完整校验 START 后才能签名，首轮回包不得超过请求。
const maxHandshakeSize = 576

// 扣除帧头、padding 的标签（1 字节）和长度（2 字节）。
var startPadding [maxHandshakeSize - codec.HeaderSize - 3]byte

// 握手读写同时保留线上完整帧，供换钥绑定本次 SERVER_HELLO 和 KEY_REQ。
func writeHandshake(ctx context.Context, link Link, id pb.HandshakeMsgId, msg proto.Message) ([]byte, error) {
	frame, err := encodeControl(codec.NewHandshakePacket(id, nil), msg)
	if err != nil {
		return nil, err
	}
	if len(frame) > maxHandshakeSize {
		return nil, session.ErrTooLarge
	}
	return frame, link.WriteRecord(ctx, frame)
}

func readHandshake(ctx context.Context, link Link, id pb.HandshakeMsgId, msg proto.Message) ([]byte, error) {
	frame, err := readRecord(ctx, link)
	if err != nil {
		return nil, err
	}
	if len(frame) > maxHandshakeSize {
		return nil, session.ProtocolError
	}
	p, err := codec.DecodeFrame(frame)
	if err != nil || p.Type != pb.PacketType_PACKET_HANDSHAKE || p.MsgID != uint16(id) {
		return nil, session.ProtocolError
	}
	if proto.Unmarshal(p.Payload, msg) != nil {
		return nil, session.ProtocolError
	}
	return frame, nil
}

func validateHello(h *pb.ServerHello, requireEncryption bool) error {
	if h.MaxPlainBytes == 0 || h.HeartbeatIntervalMs == 0 || h.HeartbeatTimeoutMs <= h.HeartbeatIntervalMs {
		return session.ProtocolError
	}
	if h.Compression != pb.CompressionType_COMPRESSION_NONE && h.Compression != pb.CompressionType_COMPRESSION_LZ4 {
		return session.ProtocolError
	}
	limit := uint32(MaxPlain)
	switch h.Encryption {
	case pb.EncryptionType_ENCRYPTION_NONE:
		if requireEncryption {
			return session.EncryptionMismatch
		}
		if h.KeyExchange != nil {
			return session.ProtocolError
		}
	case pb.EncryptionType_ENCRYPTION_AES_GCM:
		if !requireEncryption {
			return session.EncryptionMismatch
		}
		limit = MaxEncrypted
	default:
		return session.ProtocolError
	}
	if h.MaxPlainBytes > limit {
		return session.ProtocolError
	}
	return nil
}

// ClientHandshake 只在验证链路参数和完成必要的换钥后，才把连接交给认证或恢复流程。
func ClientHandshake(ctx context.Context, link Link, scheme transport.Scheme, pinned ed25519.PublicKey) (Link, *pb.ServerHello, error) {
	if scheme == transport.SchemeKCP {
		start := &pb.HandshakeStart{Padding: startPadding[:]}
		if _, err := writeHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_START, start); err != nil {
			return nil, nil, err
		}
	}
	h := new(pb.ServerHello)
	hello, err := readHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, h)
	if err != nil {
		return nil, nil, err
	}
	if err := validateHello(h, pinned != nil); err != nil {
		return nil, nil, err
	}
	if h.Encryption == pb.EncryptionType_ENCRYPTION_NONE {
		return &Conn{Link: link}, h, nil
	}
	exchange, err := secure.StartClient(h, hello, pinned)
	if err != nil {
		return nil, nil, err
	}
	request, err := writeHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_KEY_REQ, exchange.Request)
	if err != nil {
		return nil, nil, err
	}
	ack := new(pb.KeyAck)
	if _, err := readHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_KEY_ACK, ack); err != nil {
		return nil, nil, err
	}
	conn, err := exchange.Finish(link, request, ack)
	if err != nil {
		return nil, nil, err
	}
	return conn, h, nil
}

// ServerHandshake 下发每条连接独立的 Hello，启用加密时先填入换钥材料。
func ServerHandshake(ctx context.Context, link Link, scheme transport.Scheme, key *secure.ServerKey, h *pb.ServerHello) (Link, error) {
	if scheme == transport.SchemeKCP {
		start := new(pb.HandshakeStart)
		frame, err := readHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_START, start)
		if err != nil {
			return nil, err
		}
		if len(frame) != maxHandshakeSize || !bytes.Equal(start.Padding, startPadding[:]) {
			return nil, session.ProtocolError
		}
	}
	if key != nil {
		key.SignHello(h)
	}
	hello, err := writeHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_SERVER_HELLO, h)
	if err != nil {
		return nil, err
	}
	if key == nil {
		return &Conn{Link: link}, nil
	}
	req := new(pb.KeyReq)
	request, err := readHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_KEY_REQ, req)
	if err != nil {
		return nil, err
	}
	conn, ack, err := key.Accept(link, hello, request, req)
	if err != nil {
		return nil, err
	}
	if _, err := writeHandshake(ctx, link, pb.HandshakeMsgId_HANDSHAKE_KEY_ACK, ack); err != nil {
		return nil, err
	}
	return conn, nil
}
