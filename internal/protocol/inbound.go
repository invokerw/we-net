package protocol

import (
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// receiveOverflow 在持有会话锁时调用。先保存快照，结束会话并释放锁后再写日志。
func (e *Engine) receiveOverflow() {
	logger, state, rx := e.logger, e.state, e.rx.received
	queued, capacity, epoch := e.rx.queued, len(e.rx.ring), e.epoch
	e.terminate(session.ReceiveQueueFull)
	e.mu.Unlock()
	logger.Warn("session receive queue full", "sid", hex.EncodeToString(e.id[:]),
		"epoch", epoch, "state", state, "queued", queued, "capacity", capacity,
		"received", rx, "rejected", rx+1)
}

// 只有当前绑定仍然有效时才能处理该帧。
func (e *Engine) acceptFrame(b *activeBinding, frame ActiveFrame) bool {
	e.mu.Lock()
	if e.active != b {
		e.mu.Unlock()
		return false
	}
	f := frame.Control
	if e.state == session.StateClosed {
		e.mu.Unlock()
		// 强制关闭时队列已释放，迟到的应答只结束物理链路。
		if f.Kind == wire.CloseOK {
			e.disconnect(b, session.Normal)
		}
		return false
	}
	// 在同一条有序链路上，CLOSE_OK 必须覆盖 CLOSE 之前的全部 DATA。
	if (f.Kind == wire.CloseOK && (b.state != bindingCloseSent || f.Ack != e.tx.last)) ||
		(b.peerClose != 0 && f.Kind != wire.CloseOK) {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	// DATA 跳号时丢弃整帧及其捎带的 ACK，断开当前链路，保留收发进度供 RESUME 使用。
	seq := frame.Message.Seq
	if f.Kind == wire.Data && seq > e.rx.received && seq-e.rx.received > 1 {
		e.unbind(b, session.CursorMismatch)
		e.mu.Unlock()
		b.stop()
		return false
	}
	if f.Ack > e.tried {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	// 接收队列已满时仍可处理控制帧和重复消息，只有下一条新 DATA 才可能触发溢出。
	if f.Kind == wire.Data && seq > e.rx.received && e.rx.queued == len(e.rx.ring) {
		e.receiveOverflow()
		return false
	}
	now := time.Now()
	if b.state != bindingCloseSent {
		b.unbindAt = now.Add(idleTimeout)
	}
	e.acknowledge(f.Ack)
	switch f.Kind {
	case wire.Data:
		if seq <= e.rx.received {
			e.stats.Duplicates++
		} else {
			e.rx.append(frame.Message)
		}
	case wire.Ping:
		// 只在锁外等待 PONG 名额，排空和换链仍能及时唤醒读协程。
		e.mu.Unlock()
		select {
		case b.pings <- f.PingID:
			return true
		case <-b.ctx.Done():
			return false
		}
	case wire.Pong:
		b.probe.receive(f.PingID, now)
	case wire.Close:
		b.peerClose = f.Reason
		b.wake()
		if e.drainReason == 0 || (f.Reason != session.Normal && f.Reason != session.Shutdown) {
			e.finish(f.Reason, f.Reason == session.Normal)
		}
	case wire.CloseOK:
		e.finish(e.drainReason, b.peerClose == session.Normal)
		if b.peerClose == 0 {
			e.unbind(b, e.reason)
			e.mu.Unlock()
			b.stop()
			return false
		}
	}
	e.mu.Unlock()
	return true
}
