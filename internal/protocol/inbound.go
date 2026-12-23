package protocol

import (
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 已收齐双方 DONE，或对端已看到正在写出的本端 DONE 时，等待 timerLoop 提交恢复。
// 解绑和终止也会唤醒等待者，返回时重新持有会话锁。
func (e *Engine) waitRecovery() {
	changed := e.lifecycle.changed.watch()
	e.mu.Unlock()
	<-changed
	e.mu.Lock()
}

// 只有当前绑定仍然有效时才能处理该帧。若需等待补发完成，唤醒后须再次检查绑定。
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
	if (f.Kind == wire.CloseOK && (!b.closeSent() || f.Ack != e.tx.last)) ||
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
	// 先校验两个方向的补发边界，再按捎带的 ACK 释放存储空间。
	badDone := f.Kind == wire.ResumeDone && (e.state != session.StateRecovering || b.peerDone ||
		f.Epoch != b.epoch || f.Ack != e.tried || e.rx.received != e.committedPeerTried)
	newData := f.Kind == wire.Data && e.state == session.StateRecovering && seq > e.committedPeerTried
	if f.Ack > b.sent || badDone || (newData && (!b.peerDone || b.state != bindingWritingDone)) {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	if newData {
		// 对端可能在本端写调用返回前就收到 DONE 并发来 DATA。
		e.waitRecovery()
		if e.active != b || e.state != session.StateActive {
			e.mu.Unlock()
			return false
		}
	}
	// 接收队列已满时仍可处理控制帧和重复消息，只有下一条新 DATA 才可能触发溢出。
	// 清空队列前先保存快照，释放锁后再写日志。
	if f.Kind == wire.Data && seq > e.rx.received && e.rx.queued == len(e.rx.ring) {
		logger, state, rx := e.logger, e.state, e.rx.received
		queued, capacity := e.rx.queued, len(e.rx.ring)
		e.terminate(session.ReceiveQueueFull)
		e.mu.Unlock()
		logger.Warn("session receive queue full", "sid", hex.EncodeToString(e.id[:]),
			"epoch", b.epoch, "state", state, "queued", queued, "capacity", capacity,
			"received", rx, "rejected", seq)
		return false
	}
	now := time.Now()
	if !b.closeSent() {
		b.unbindAt = now.Add(idleTimeout)
	}
	e.acknowledge(f.Ack)
	switch f.Kind {
	case wire.ResumeDone:
		b.peerDone = true
		b.wake()
		if b.localDone() {
			// 后续帧（包括 CLOSE）不能越过已满足条件的恢复完成事件。
			e.waitRecovery()
		}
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
		if !b.canDrain() || (f.Reason != session.Normal && f.Reason != session.Shutdown) {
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
	active := e.active == b // 等待恢复期间可能已换链
	e.mu.Unlock()
	return active
}
