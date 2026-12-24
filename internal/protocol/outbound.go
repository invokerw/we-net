package protocol

import (
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// outbound 只携带一种写请求。DATA 与历史共享原文，控制帧在写出时补入 ACK。
type outbound struct {
	data    *sendEntry
	control *wire.Control
}

// enqueue 和入队历史的更新共用 Engine.mu。被历史覆盖的条目可能仍在
// writeCh 等待首发或补发，直到实际开始写出才从缓冲统计中扣除。
func (b *activeBinding) enqueue(item, evicted *sendEntry) {
	if evicted != nil && evicted.seq > b.sent && (b.state == bindingActive || evicted.seq <= b.engine.tried) {
		b.queueOnlyBytes += uint64(len(evicted.payload))
	}
	if b.state == bindingActive {
		b.writeCh <- outbound{data: item}
	}
}

// queueRange 在会话锁内提交已校验完整的 (after, end]，序号达到上限时也不会回绕。
func (b *activeBinding) queueRange(after, end uint64) {
	for after < end {
		after++
		b.writeCh <- outbound{data: b.engine.tx.lookup(after)}
	}
}

// queueReplay 接管握手保留的补发引用。握手期间被覆盖的条目只在写队列中计费。
func (b *activeBinding) queueReplay(replay []*sendEntry) {
	for _, item := range replay {
		if item.seq <= b.engine.tx.floor {
			b.queueOnlyBytes += uint64(len(item.payload))
		}
		b.writeCh <- outbound{data: item}
	}
}

func (b *activeBinding) writeData(item *sendEntry) error {
	e := b.engine
	body, err := e.codec.EncodeBody(item.payload)
	e.mu.Lock()
	if e.active != b || e.state == session.StateClosed {
		e.mu.Unlock()
		return nil
	}
	if err != nil {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return nil
	}
	// ACK 可能早于 WriteData 返回。只有真正开始首发才释放待发名额。
	retry := item.seq <= e.tried
	if !retry {
		e.tried = item.seq
		e.sendChanged.wake()
	}
	if item.seq <= e.tx.floor {
		b.queueOnlyBytes -= uint64(len(item.payload))
	}
	b.sent = item.seq
	ack := e.rx.received
	e.mu.Unlock()

	if err := b.link.WriteData(b.ctx, body, item.seq, ack); err != nil {
		return err
	}
	e.mu.Lock()
	if e.active == b && e.state != session.StateClosed {
		e.stats.Sent++
		if retry {
			e.stats.Retransmits++
		}
	}
	e.mu.Unlock()
	return nil
}

// 控制帧到达队首时通知 timerLoop。每个绑定只有一个写者，最多有一个请求等待答复。
func (b *activeBinding) writeFrame(msg outbound) error {
	if msg.data != nil {
		return b.writeData(msg.data)
	}
	f := msg.control
	select {
	case b.events <- bindingEvent{head: f}:
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
	select {
	case send := <-b.writeReady:
		if !send {
			return nil
		}
	case <-b.ctx.Done():
		return b.ctx.Err()
	}

	if err := b.link.WriteControl(b.ctx, *f); err != nil {
		return err
	}
	if f.Kind == wire.ResumeDone {
		select {
		case b.events <- bindingEvent{written: f.Kind}:
		case <-b.ctx.Done():
			return b.ctx.Err()
		}
	}
	return nil
}
