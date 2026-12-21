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
	if e.active != b || e.state == session.StateClosed {
		e.mu.Unlock()
		return false
	}
	f := frame.Control
	// 收到跳号的 DATA 时丢弃整帧，包括捎带的 ACK。
	// 收到旧版 Gap 请求时也要重新发起双向恢复。
	seq := frame.Message.Seq
	gap := f.Kind == wire.Data && seq > e.rx.received && seq-e.rx.received > 1
	legacyGap := f.Kind == wire.ACK && f.Flags == wire.Gap && f.Ack >= e.tx.ack && f.Ack <= b.sent
	if gap || legacyGap {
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
	b.lastIn = now
	if f.Ack > e.tx.ack {
		e.tx.acknowledge(f.Ack)
		b.resetRTO(now)
	}
	switch f.Kind {
	case wire.ResumeDone:
		b.peerDone = true
		e.completeResume(b)
	case wire.Data:
		if seq <= e.rx.received {
			e.stats.Duplicates++
			b.advertise()
			break
		}
		e.rx.append(frame.Message)
		if e.rx.received-b.advertised >= ackEvery {
			b.advertise()
		} else if b.ackBy.IsZero() {
			b.ackBy = now.Add(ackDelay)
			wake(b.timer)
		}
	case wire.Ping:
		b.pongID, b.pongPending = f.PingID, true
		b.advertise()
	case wire.Pong:
		if f.PingID == b.pingID && !b.pingAt.IsZero() {
			sample := now.Sub(b.pingAt)
			if b.srtt == 0 {
				b.srtt = sample
			} else {
				b.srtt += (sample - b.srtt) / 8
			}
			b.pingAt = time.Time{}
			wake(b.timer)
		}
	case wire.Close:
		e.finish(f.Reason, f.Reason == session.Normal)
		e.unbind(b, f.Reason)
		e.mu.Unlock()
		b.stop()
		return false
	}
	e.mu.Unlock()
	return true
}

func (b *activeBinding) advertise() {
	b.ackNow = true
	wake(b.writer)
}
