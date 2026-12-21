package protocol

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/session"
)

const (
	ackDelay      = 20 * time.Millisecond
	ackEvery      = 16
	initialRTO    = 500 * time.Millisecond
	resumeTimeout = 10 * time.Second
	probeInterval = 10 * time.Second
	idleTimeout   = 30 * time.Second
	closeGrace    = 250 * time.Millisecond
)

// rto 根据平滑往返时间和延迟 ACK 的上限估算确认超时，首个样本到达前使用初始值。
func (b *activeBinding) rto() time.Duration {
	if b.srtt == 0 {
		return initialRTO
	}
	return min(3*time.Second, max(200*time.Millisecond, 2*b.srtt+ackDelay))
}

// resetRTO 在开始等待确认或 ACK 推进时重置连续超时次数。
// 若仍有未确认的 DATA，从 now 重新计时，否则停止等待确认的计时。
func (b *activeBinding) resetRTO(now time.Time) {
	b.timeouts = 0
	b.rtoStart = time.Time{}
	if b.engine.tx.ack < b.sent {
		b.rtoStart = now
	}
	wake(b.timer)
}

// 用一个定时器统一管理延迟 ACK、最早未确认 DATA 的超时、心跳探测、
// 链路存活检查和本次绑定的补发截止时间。
func (b *activeBinding) timerLoop() {
	e := b.engine
	t := time.NewTimer(idleTimeout)
	defer t.Stop()
	for {
		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		var resumeBy time.Time
		if e.state == session.StateRecovering {
			resumeBy = e.lifecycle.activeSince.Add(resumeTimeout)
			if !resumeBy.After(now) {
				// 保留当前绑定，以便在限定时间内完成 CLOSE 交换。
				// 清空队列前先记录补发进度，释放锁后再写日志。
				logger, sent, acked := e.logger, b.sent, e.tx.ack
				received, handled := e.rx.received, e.rx.handled
				localDone, peerDone := b.localDone, b.peerDone
				e.terminate(session.SessionGone)
				e.mu.Unlock()
				logger.Warn("session resume timeout", "sid", hex.EncodeToString(e.id[:]),
					"epoch", b.epoch, "timeout", resumeTimeout,
					"sent", sent, "acked", acked, "replay_end", b.replayEnd,
					"received", received, "handled", handled, "peer_replay_end", b.peerReplayEnd,
					"local_done", localDone, "peer_done", peerDone)
				continue
			}
		}
		next := b.closeBy
		if next.IsZero() {
			next = b.deadline(now)
			if !resumeBy.IsZero() && resumeBy.Before(next) {
				next = resumeBy
			}
		}
		if !next.After(now) {
			e.unbind(b, context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		e.mu.Unlock()
		t.Reset(time.Until(next))
		select {
		case <-t.C:
		case <-b.timer:
		case <-b.ctx.Done():
			return
		}
	}
}

// deadline 执行已到期的任务，返回下一个绝对截止时间。
// 若返回的时间已到，调用方须在本次绑定代次检查仍有效时解绑。
func (b *activeBinding) deadline(now time.Time) time.Time {
	next := b.lastIn.Add(idleTimeout)
	if !next.After(now) {
		return next
	}
	if !b.ackBy.IsZero() {
		if !b.ackBy.After(now) {
			b.ackBy = time.Time{}
			b.advertise()
		} else if b.ackBy.Before(next) {
			next = b.ackBy
		}
	}
	if !b.rtoStart.IsZero() {
		due := b.rtoStart.Add(b.rto())
		if !due.After(now) {
			// 前两次超时用 PING 探测，第三次仍无确认进展就断链，由恢复流程补发。
			b.timeouts++
			switch b.timeouts {
			case 1, 2:
				b.pingPending = true
			default:
				return now
			}
			wake(b.writer)
			b.rtoStart = now
			due = now.Add(b.rto())
		}
		if due.Before(next) {
			next = due
		}
	}
	if !b.pingPending {
		last := b.lastIn
		if b.lastOut.After(last) {
			last = b.lastOut
		}
		due := last.Add(probeInterval)
		if !due.After(now) {
			b.pingPending = true
			wake(b.writer)
		} else if due.Before(next) {
			next = due
		}
	}
	return next
}
