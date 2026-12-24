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
func (e *Engine) acceptFrame(b *activeBinding, f wire.Packet) bool {
	e.mu.Lock()
	if e.active != b {
		e.mu.Unlock()
		return false
	}
	closeOK := f.Type == wire.TypeSession && f.MsgID == wire.CloseOK
	if e.state == session.StateClosed {
		e.mu.Unlock()
		// 强制关闭时队列已释放，迟到的应答只结束物理链路。
		if closeOK {
			e.disconnect(b, session.Normal)
		}
		return false
	}
	// 在同一条有序链路上，CLOSE_OK 必须覆盖 CLOSE 之前的全部 DATA。
	if (closeOK && (!b.closeSent || f.Ack != e.tx.last)) || (b.peerClose != 0 && !closeOK) {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	// DATA 跳号时丢弃整帧及其捎带的 ACK，断开当前链路，保留收发进度供 RESUME 使用。
	seq := f.Seq
	if f.Type == wire.TypeApp && seq > e.rx.received && seq-e.rx.received > 1 {
		e.unbind(session.CursorMismatch)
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
	if f.Type == wire.TypeApp && seq > e.rx.received && e.rx.queued == len(e.rx.ring) {
		e.receiveOverflow()
		return false
	}
	now := time.Now()
	if !b.closeSent {
		b.unbindAt = now.Add(idleTimeout)
	}
	e.acknowledge(f.Ack)
	switch f.Type {
	case wire.TypeApp:
		if seq <= e.rx.received {
			e.stats.Duplicates++
		} else {
			e.rx.append(f)
		}
	case wire.TypeSession:
		switch f.MsgID {
		case wire.Ping:
			b.queuePong(f.PingID())
		case wire.Pong:
			b.probe.receive(f.PingID(), now)
		case wire.Close:
			b.peerClose = f.Reason()
			if e.drainReason == 0 || (b.peerClose != session.Normal && b.peerClose != session.Shutdown) {
				e.finish(b.peerClose, b.peerClose == session.Normal)
			} else {
				b.wake()
			}
		case wire.CloseOK:
			e.finish(e.drainReason, b.peerClose == session.Normal)
			if b.peerClose == 0 {
				e.unbind(e.reason)
				e.mu.Unlock()
				b.stop()
				return false
			}
		}
	}
	active := e.active == b // 等待 PONG 名额时可能已换链
	e.mu.Unlock()
	return active
}

// PONG 满时在锁外等待。写出、排空和解绑都会唤醒读协程。
func (b *activeBinding) queuePong(id uint64) {
	e := b.engine
	for e.active == b && e.state == session.StateActive && e.drainReason == 0 {
		if b.pongs < e.sendLimit {
			b.pongs++
			b.writeCh <- outbound{msgID: wire.Pong, pingID: id}
			return
		}
		changed := e.sendChanged.watch()
		e.mu.Unlock()
		<-changed
		e.mu.Lock()
	}
}
