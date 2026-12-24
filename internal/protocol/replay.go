package protocol

import (
	"context"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

type replayLink interface {
	readReplay(context.Context, *wire.DataCodec) (wire.Received, uint64, error)
	WriteData(context.Context, wire.DataBody, uint64, uint64) error
}

// Replay 在 RESUME_OK 和 READY 之间交换缺失的 DATA。双向都有缺口时并发读写，
// 避免双方都填满发送缓冲后等待对端读取。返回前收回读写权，握手才可继续。
func (p *PreparedBinding) Replay(ctx context.Context, link replayLink) error {
	if len(p.replay) == 0 {
		return p.receiveReplay(ctx, link)
	}
	if p.Local.Rx == p.peerEnd {
		return p.sendReplay(ctx, link)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := p.sendReplay(ctx, link); err != nil {
			cancel(err)
		}
	}()
	if err := p.receiveReplay(ctx, link); err != nil {
		cancel(err)
	}
	<-done
	return context.Cause(ctx)
}

// 补发使用预留时保留的原文和原序号，不占首发名额，也不推进 tried。
func (p *PreparedBinding) sendReplay(ctx context.Context, link replayLink) error {
	e := p.engine
	for _, item := range p.replay {
		body, err := e.codec.EncodeBody(item.payload)
		if err != nil {
			return err
		}
		e.mu.Lock()
		if err := p.check(); err != nil {
			e.mu.Unlock()
			return err
		}
		p.sent = item.seq
		ack := e.rx.received
		e.mu.Unlock()
		if err := link.WriteData(ctx, body, item.seq, ack); err != nil {
			return err
		}
		e.mu.Lock()
		if err := p.check(); err != nil {
			e.mu.Unlock()
			return err
		}
		e.stats.Sent++
		e.stats.Retransmits++
		if item.seq == e.tried {
			p.replay = nil
		}
		e.mu.Unlock()
	}
	return nil
}

// 每条 DATA 入队就保存接收进度。若握手中断，下一轮从新的 received 之后续传。
// 对端捎带的 ACK 只做越界检查，成功提交绑定时再采纳 READY 的最终确认。
func (p *PreparedBinding) receiveReplay(ctx context.Context, link replayLink) error {
	e := p.engine
	for received := p.Local.Rx; received < p.peerEnd; received++ {
		msg, ack, err := link.readReplay(ctx, e.codec)
		if err != nil {
			return err
		}
		e.mu.Lock()
		if err := p.check(); err != nil {
			e.mu.Unlock()
			return err
		}
		if msg.Seq != e.rx.received+1 || ack > p.sent {
			e.mu.Unlock()
			return session.ProtocolError
		}
		if e.rx.queued == len(e.rx.ring) {
			e.receiveOverflow()
			return session.ReceiveQueueFull
		}
		e.rx.replayEnd = p.peerEnd
		e.rx.append(msg)
		e.mu.Unlock()
	}
	return nil
}
