package client

import (
	"context"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// open 收到 OPEN_OK 就保存会话身份。READY 的结果不确定时，下一次拨号用原身份恢复。
func (c *Client) open(ctx context.Context, b *protocol.Binding, l *logicalSession) (err error) {
	codec, err := b.Offer.DataCodec()
	if err != nil {
		return err
	}
	if err := b.WritePacket(ctx, wire.NewOpenPacket()); err != nil {
		return err
	}
	opened, err := response(ctx, b, wire.OpenOK)
	if err != nil {
		return err
	}
	sid, token := opened.Credentials()
	e, err := protocol.NewEngine(sid, c.limits, codec)
	if err != nil {
		return err
	}
	e.SetLogger(c.logger)
	l.token, l.offer = token, b.Offer
	l.events = e.Subscribe(nil)
	l.notified = l.events.Started()
	c.mu.Lock()
	l.engine = e
	c.mu.Unlock()
	defer func() {
		if err != nil {
			e.Detach()
		}
	}()

	if err := b.WritePacket(ctx, wire.NewReadyPacket(1, 0)); err != nil {
		return err
	}
	ok, err := response(ctx, b, wire.ReadyOK)
	if err != nil {
		return err
	}
	if ok.Epoch() != 1 || ok.Ack != 0 {
		return session.ProtocolError
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return e.CommitOpen(b)
}
