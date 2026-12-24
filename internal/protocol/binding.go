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
func (b *Binding) WriteControl(ctx context.Context, f wire.Control) error {
	p, err := f.AppendFrame(nil)
	if err != nil {
		return err
	}
	return b.channel.WriteRecord(ctx, p)
}

// Reject 发送拒绝帧，结束候选链路的握手。
func (b *Binding) Reject(ctx context.Context, reason session.Reason) {
	record, err := (wire.Control{Kind: wire.Reject, Reason: reason}).AppendFrame(nil)
	if err == nil {
		secure.RejectRecord(ctx, b.channel, record)
	}
}

// WriteData 按本次写入的序号和确认进度组帧，再交给当前链路。
func (b *Binding) WriteData(ctx context.Context, body wire.DataBody, seq, ack uint64) error {
	p, err := body.AppendFrame(nil, seq, ack)
	if err != nil {
		return err
	}
	return b.channel.WriteRecord(ctx, p)
}

// ReadCandidate 只接受指定类型的握手帧。客户端可以接受 REJECT，
// 服务端首次读取时可同时接受 OPEN 和 RESUME。出错时不返回任何序号水位。
func (b *Binding) ReadCandidate(ctx context.Context, expected ...wire.Kind) (wire.Control, error) {
	p, err := b.channel.ReadRecord(ctx)
	if err != nil {
		return wire.Control{}, err
	}
	f, err := wire.DecodeControl(p)
	if err != nil {
		return wire.Control{}, err
	}
	if f.Kind >= wire.Open && f.Kind <= wire.Reject {
		if slices.Contains(expected, f.Kind) {
			return f, nil
		}
	}
	return wire.Control{}, wire.ErrInvalidFrame
}

// readReplay 只接受本轮缺失的 DATA 或对端的明确拒绝。最后一条 DATA 后交回握手读取 READY。
func (b *Binding) readReplay(ctx context.Context, codec *wire.DataCodec) (wire.Received, uint64, error) {
	record, err := b.channel.ReadRecord(ctx)
	if err != nil {
		return wire.Received{}, 0, err
	}
	if len(record) > 0 && wire.Kind(record[0]) == wire.Reject {
		f, err := wire.DecodeControl(record)
		if err != nil {
			return wire.Received{}, 0, err
		}
		return wire.Received{}, 0, f.Reason
	}
	return codec.Decode(record)
}

// ActiveFrame 的所有帧都使用 Control.Kind 和 Control.Ack，DATA 帧还包含 Message。
type ActiveFrame struct {
	Control wire.Control
	Message wire.Received
}

// ReadActive 只接受绑定生效后的 DATA 和控制帧。整帧解码通过后才向引擎返回 ACK。
func (b *Binding) ReadActive(ctx context.Context, c *wire.DataCodec) (ActiveFrame, error) {
	p, err := b.channel.ReadRecord(ctx)
	if err != nil {
		return ActiveFrame{}, err
	}
	if len(p) == 0 {
		return ActiveFrame{}, wire.ErrInvalidFrame
	}
	if wire.Kind(p[0]) == wire.Data {
		if c == nil {
			return ActiveFrame{}, wire.ErrInvalidFrame
		}
		msg, ack, err := c.Decode(p)
		if err != nil {
			return ActiveFrame{}, err
		}
		return ActiveFrame{Control: wire.Control{Kind: wire.Data, Ack: ack}, Message: msg}, nil
	}
	f, err := wire.DecodeControl(p)
	if err != nil {
		return ActiveFrame{}, err
	}
	switch f.Kind {
	case wire.Ping, wire.Pong, wire.Close, wire.CloseOK:
		return ActiveFrame{Control: f}, nil
	default:
		return ActiveFrame{}, wire.ErrInvalidFrame
	}
}
