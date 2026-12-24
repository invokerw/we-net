package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// outbound 只携带一种写请求。DATA 与历史共享原文，控制帧在写出时补入 ACK。
type outbound struct {
	data    *sendEntry
	control *wire.Control
}

// enqueue 和入队历史的更新共用 Engine.mu。被历史覆盖的条目可能仍在
// writeCh 等待首发，直到实际开始写出才从缓冲统计中扣除。
func (b *activeBinding) enqueue(item, evicted *sendEntry) {
	if evicted != nil && evicted.seq > b.engine.tried {
		b.queueOnlyBytes += uint64(len(evicted.payload))
	}
	b.writeCh <- outbound{data: item}
}

// queueRange 在会话锁内提交已校验完整的 (after, end]，序号达到上限时也不会回绕。
func (b *activeBinding) queueRange(after, end uint64) {
	for after < end {
		after++
		b.writeCh <- outbound{data: b.engine.tx.lookup(after)}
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
	// ACK 可能早于 WriteData 返回，开始写出时就更新进度并释放待发名额。
	e.tried = item.seq
	e.sendChanged.wake()
	if item.seq <= e.tx.floor {
		b.queueOnlyBytes -= uint64(len(item.payload))
	}
	ack := e.rx.received
	e.mu.Unlock()

	if err := b.link.WriteData(b.ctx, body, item.seq, ack); err != nil {
		return err
	}
	e.mu.Lock()
	if e.active == b && e.state != session.StateClosed {
		e.stats.Sent++
	}
	e.mu.Unlock()
	return nil
}

// 控制帧与 DATA 在同一把会话锁下入队，共用一个 FIFO。
func (b *activeBinding) queueControl(f wire.Control) {
	b.writeCh <- outbound{control: &f}
}

func (b *activeBinding) writeFrame(msg outbound) error {
	if msg.data != nil {
		return b.writeData(msg.data)
	}
	e := b.engine
	e.mu.Lock()
	send := e.active == b && b.prepareControl(msg.control)
	e.mu.Unlock()
	if !send {
		return nil
	}
	return b.link.WriteControl(b.ctx, *msg.control)
}

// 控制帧到达队首时才补入最新 ACK、开始计时并允许对应的应答。
func (b *activeBinding) prepareControl(f *wire.Control) bool {
	e := b.engine
	f.Ack = e.rx.received
	if e.state == session.StateClosed {
		if f.Kind == wire.Close && b.peerClose == 0 {
			f.Reason = e.reason
			return true
		}
		return f.Kind == wire.CloseOK
	}
	switch f.Kind {
	case wire.Close:
		f.Reason = e.drainReason
		b.unbindAt = time.Now().Add(idleTimeout)
		b.closeSent = true
	case wire.Ping:
		f.PingID = b.probe.start(time.Now())
	case wire.Pong:
		if b.pongs == e.sendLimit {
			e.sendChanged.wake()
		}
		b.pongs--
	}
	return true
}
