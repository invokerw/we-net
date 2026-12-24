// Package protocol 在有序的物理链路上收发 we-net 协议帧。
package protocol

import (
	"context"
	"slices"

	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
)

// Binding 持有一条物理链路，允许一个读协程和一个写协程并发工作。
type Binding struct {
	channel secure.RecordLink
	Offer
}

// Offer 保存握手参数，在加密链路上需通过认证。协议版本由握手头固定。
type Offer struct {
	secure.Hello
}

// DataCodec 根据服务端 HELLO 中的配置创建双向共用的数据编解码器。
func (o Offer) DataCodec() (*wire.DataCodec, error) {
	codec, err := wire.NewDataCodec(int(o.MaxPlain), wire.Compression(o.Compression))
	if err != nil {
		return nil, session.Incompatible
	}
	return codec, nil
}

// CheckResume 在客户端提交令牌前、服务端预留链路前检查恢复参数。
func (o Offer) CheckResume(next Offer) error {
	if o.Encrypted != next.Encrypted {
		return session.EncryptionMismatch
	}
	if o.Hello != next.Hello {
		return session.Incompatible
	}
	return nil
}

// ClientBinding 按当前会话的安全策略完成链路握手，失败时关闭链路。
// 返回的候选链路还需通过 OPEN 或 RESUME 绑定到逻辑会话。
func ClientBinding(ctx context.Context, link transport.Link, scheme string, policy *secure.ClientPolicy) (*Binding, error) {
	if scheme == transport.SchemeKCP {
		if err := secure.WriteStart(ctx, link); err != nil {
			link.Close()
			return nil, err
		}
	}
	channel, h, err := policy.Handshake(ctx, link)
	if err != nil {
		link.Close()
		return nil, err
	}
	return &Binding{channel: channel, Offer: Offer{Hello: h}}, nil
}

// ServerBinding 发送服务端握手参数。配置了密钥池时先完成换钥，再接收会话请求。
func ServerBinding(ctx context.Context, link transport.Link, scheme string, pool *secure.KeyPool, h secure.Hello) (*Binding, error) {
	if scheme == transport.SchemeKCP {
		if err := secure.ReadStart(ctx, link); err != nil {
			link.Close()
			return nil, err
		}
	}
	h.Encrypted = pool != nil
	channel, err := secure.Server(ctx, link, pool, h)
	if err != nil {
		link.Close()
		return nil, err
	}
	return &Binding{channel: channel, Offer: Offer{Hello: h}}, nil
}

func (b *Binding) Close() error { return b.channel.Close() }

// WritePacket 将一个完整的包写为一条记录。
func (b *Binding) WritePacket(ctx context.Context, p wire.Packet) error {
	record, err := p.Encode()
	if err != nil {
		return err
	}
	return b.channel.WriteRecord(ctx, record)
}

// Reject 发送拒绝帧，结束候选链路的握手。
func (b *Binding) Reject(ctx context.Context, reason session.Reason) {
	record, err := wire.NewRejectPacket(reason).Encode()
	if err == nil {
		secure.RejectRecord(ctx, b.channel, record)
	}
}

// readPacket 完成整包校验和 DATA 解压后才返回 ACK。握手阶段不提供 DATA 编解码器。
func (b *Binding) readPacket(ctx context.Context, codec *wire.DataCodec) (wire.Packet, error) {
	record, err := b.channel.ReadRecord(ctx)
	if err != nil {
		return wire.Packet{}, err
	}
	p, err := wire.DecodePacket(record)
	if err != nil || p.Type != wire.TypeApp {
		return p, err
	}
	// Session.Send 和 OnMessage 使用原始字节载荷，不能静默丢弃其他业务消息编号。
	if codec == nil || p.MsgID != wire.Data {
		return wire.Packet{}, wire.ErrInvalidFrame
	}
	return codec.DecodeData(p)
}

// ReadCandidate 只接受指定 MsgID 的会话握手包。客户端可以接受 REJECT，
// 服务端首次读取时可同时接受 OPEN 和 RESUME。
func (b *Binding) ReadCandidate(ctx context.Context, expected ...uint16) (wire.Packet, error) {
	p, err := b.readPacket(ctx, nil)
	if err != nil {
		return wire.Packet{}, err
	}
	if p.Type != wire.TypeSession || !slices.Contains(expected, p.MsgID) {
		return wire.Packet{}, wire.ErrInvalidFrame
	}
	switch p.MsgID {
	case wire.Open, wire.OpenOK, wire.Resume, wire.ResumeOK, wire.Ready, wire.ReadyOK, wire.Reject:
		return p, nil
	default:
		return wire.Packet{}, wire.ErrInvalidFrame
	}
}

// readReplay 只接受本轮缺失的 DATA 或对端的明确拒绝。最后一条 DATA 后交回握手读取 READY。
func (b *Binding) readReplay(ctx context.Context, codec *wire.DataCodec) (wire.Packet, error) {
	p, err := b.readPacket(ctx, codec)
	if err != nil {
		return wire.Packet{}, err
	}
	switch {
	case p.Type == wire.TypeApp:
		return p, nil
	case p.Type == wire.TypeSession && p.MsgID == wire.Reject:
		return wire.Packet{}, p.Reason()
	default:
		return wire.Packet{}, wire.ErrInvalidFrame
	}
}

// ReadActive 只接受绑定生效后的 DATA、心跳和关闭包。
func (b *Binding) ReadActive(ctx context.Context, codec *wire.DataCodec) (wire.Packet, error) {
	p, err := b.readPacket(ctx, codec)
	if err != nil {
		return wire.Packet{}, err
	}
	switch p.Type {
	case wire.TypeApp:
		return p, nil
	case wire.TypeSession:
		switch p.MsgID {
		case wire.Ping, wire.Pong, wire.Close, wire.CloseOK:
			return p, nil
		}
	}
	return wire.Packet{}, wire.ErrInvalidFrame
}
