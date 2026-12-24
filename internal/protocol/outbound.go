package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// outbound 只携带一种写请求。DATA 与历史共享原文，控制帧在写出时补入 ACK。
type outbound struct {
	data   *sendEntry
	msgID  uint16
	pingID uint64 // PONG 原样回送对端的探测编号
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
	packet, err := e.codec.NewDataPacket(item.seq, 0, item.payload)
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
	// ACK 可能早于 WritePacket 返回，开始写出时就更新进度并释放待发名额。
	e.tried = item.seq
	e.sendChanged.wake()
	if item.seq <= e.tx.floor {
		b.queueOnlyBytes -= uint64(len(item.payload))
	}
	packet.Ack = e.rx.received
	e.mu.Unlock()

	if err := b.link.WritePacket(b.ctx, packet); err != nil {
		return err
	}
	e.mu.Lock()
	if e.active == b && e.state != session.StateClosed {
		e.stats.Sent++
	}
	e.mu.Unlock()
	return nil
}

func (b *activeBinding) writeFrame(msg outbound) error {
	if msg.data != nil {
		return b.writeData(msg.data)
	}
	e := b.engine
	e.mu.Lock()
	packet, send := b.prepareControl(msg)
	e.mu.Unlock()
	if !send {
		return nil
	}
	return b.link.WritePacket(b.ctx, packet)
}

// 控制包到达队首时才确定最新 ACK、开始计时并允许对应的应答。
func (b *activeBinding) prepareControl(msg outbound) (wire.Packet, bool) {
	e := b.engine
	if e.active != b {
		return wire.Packet{}, false
	}
	ack := e.rx.received
	if e.state == session.StateClosed && msg.msgID != wire.CloseOK {
		if msg.msgID == wire.Close && b.peerClose == 0 {
			return wire.NewClosePacket(e.reason, ack), true
		}
		return wire.Packet{}, false
	}
	switch msg.msgID {
	case wire.Close:
		b.unbindAt = time.Now().Add(idleTimeout)
		b.closeSent = true
		return wire.NewClosePacket(e.drainReason, ack), true
	case wire.CloseOK:
		return wire.NewCloseOKPacket(ack), true
	case wire.Ping:
		return wire.NewPingPacket(b.probe.start(time.Now()), ack), true
	case wire.Pong:
		if b.pongs == e.sendLimit {
			e.sendChanged.wake()
		}
		b.pongs--
		return wire.NewPongPacket(msg.pingID, ack), true
	default:
		return wire.Packet{}, false
	}
}
