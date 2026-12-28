// Package protocol 在有序记录上传输会话帧。每条记录恰好是一帧。
package protocol

import (
	"context"
	"errors"
	"fmt"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol/secure"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"

	"google.golang.org/protobuf/proto"
)

// 传输层记录含帧头。启用加密后还要预留 GCM 标签。
const MaxPlain = transport.MaxRecordSize - codec.HeaderSize
const MaxEncrypted = MaxPlain - 16

type Link = secure.RecordLink

// Conn 用指针标识一次接入。自定义驱动返回的 Link 值可能无法直接比较。
type Conn struct{ Link }

var controlCodec = codec.NewPacketCodec(codec.CompressionConfig{})

func Read(ctx context.Context, link Link) (*codec.Packet, error) {
	data, err := link.ReadRecord(ctx)
	if err != nil {
		if errors.Is(err, transport.ErrRecordTooLarge) || errors.Is(err, secure.ErrAuthentication) {
			return nil, fmt.Errorf("%w: %w", session.ProtocolError, err)
		}
		return nil, err
	}
	p, err := controlCodec.DecodePacket(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", session.ProtocolError, err)
	}
	return p, nil
}

func WriteControl(ctx context.Context, link Link, id pb.SessionMsgId, msg proto.Message) error {
	if proto.Size(msg) > MaxEncrypted {
		return session.ErrTooLarge
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	data, err := controlCodec.EncodePacket(codec.NewSessionPacket(id, payload))
	if err != nil {
		return err
	}
	return link.WriteRecord(ctx, data)
}

func ReadControl(ctx context.Context, link Link, id pb.SessionMsgId, msg proto.Message) error {
	p, err := Read(ctx, link)
	if err != nil {
		return err
	}
	if p.Type != pb.PacketType_PACKET_SESSION || p.MsgID != uint16(id) || proto.Unmarshal(p.Payload, msg) != nil {
		return session.ProtocolError
	}
	return nil
}
