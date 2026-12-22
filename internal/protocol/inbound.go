package protocol

import (
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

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
	if (f.Kind == wire.CloseOK && (!b.closeSent || f.Ack != e.tx.last)) ||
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
		f.Epoch != b.epoch || f.Ack != b.replayEnd || e.rx.received != b.peerReplayEnd)
	newData := f.Kind == wire.Data && e.state == session.StateRecovering && seq > b.peerReplayEnd
	if f.Ack > b.sent || badDone || (newData && !(b.peerDone && b.writingDone)) {
		e.terminate(session.ProtocolError)
		e.mu.Unlock()
		return false
	}
	if newData {
		// 本端写调用返回前，对端就可能已收到 DONE 并发来 DATA。
		// 等待本次写入提交或当前绑定失效。
		changed := e.lifecycle.changed.watch()
		e.mu.Unlock()
		<-changed
		e.mu.Lock()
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
	if !b.closeSent {
		b.unbindAt = now.Add(idleTimeout)
	}
	e.tx.acknowledge(f.Ack)
	switch f.Kind {
	case wire.ResumeDone:
		b.peerDone = true
		e.completeResume(b)
	case wire.Data:
		if seq <= e.rx.received {
			e.stats.Duplicates++
		} else {
			e.rx.append(frame.Message)
		}
	case wire.Ping:
		if !b.closeSent {
			// 槽位满时在锁外等待，避免阻塞写协程。CLOSE 发出后不再发送心跳。
			e.mu.Unlock()
			select {
			case b.pong <- f.PingID:
				wake(b.writer)
				return true
			case <-b.ctx.Done():
				return false
			}
		}
	case wire.Pong:
		if f.PingID == b.pingID && !b.pingAt.IsZero() {
			sample := now.Sub(b.pingAt)
			if b.srtt == 0 {
				b.srtt = sample
			} else {
				b.srtt += (sample - b.srtt) / 8
			}
			b.pingAt = time.Time{}
		}
	case wire.Close:
		b.peerClose = f.Reason
		// 双方都在排空时，先写完自己的 DATA 和 CLOSE，再回复 CLOSE_OK。
		// 若首发仍依赖对端的 RESUME_DONE，收到 CLOSE 后已无法继续。
		if e.drainReason != 0 && (f.Reason == session.Normal || f.Reason == session.Shutdown) &&
			(e.state == session.StateActive || e.tx.last == b.replayEnd) {
			wake(b.writer)
		} else {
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
