package protocol

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/session"
)

const (
	probeInterval = 5 * time.Second
	resumeTimeout = 10 * time.Second
	idleTimeout   = 30 * time.Second
	closeGrace    = 250 * time.Millisecond
)

// 定时心跳同时交换累计确认，收发 DATA 和 ACK 进度都不改变心跳周期。
// 同一个定时器还负责链路失联、恢复和关闭的截止时间。
func (b *activeBinding) timerLoop() {
	e := b.engine
	nextPing := time.Now().Add(probeInterval)
	t := time.NewTimer(probeInterval)
	defer t.Stop()
	for {
		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		next := b.unbindAt
		if e.state == session.StateRecovering {
			resumeBy := e.lifecycle.activeSince.Add(resumeTimeout)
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
			if resumeBy.Before(next) {
				next = resumeBy
			}
		}
		if !next.After(now) {
			e.unbind(b, context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		var changed <-chan struct{}
		if e.state != session.StateClosed {
			// 关闭时状态通知会唤醒定时器，立即改用较短的关闭期限。
			changed = e.lifecycle.changed.watch()
			if !b.closeSent {
				if !nextPing.After(now) {
					b.pingPending = true
					wake(b.writer)
					nextPing = now.Add(probeInterval)
				}
				if nextPing.Before(next) {
					next = nextPing
				}
			}
		}
		e.mu.Unlock()
		t.Reset(time.Until(next))
		select {
		case <-t.C:
		case <-changed:
		case <-b.ctx.Done():
			return
		}
	}
}
