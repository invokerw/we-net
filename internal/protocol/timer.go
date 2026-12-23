package protocol

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

const (
	probeInterval = 5 * time.Second
	resumeTimeout = 10 * time.Second
	idleTimeout   = 30 * time.Second
	closeGrace    = 250 * time.Millisecond
)

// 同时最多排队一次探测。RTT 从实际写 PING 时开始计算，不含排队时间。
type heartbeat struct {
	queued bool
	id     uint64
	at     time.Time
	srtt   time.Duration
}

func (p *heartbeat) start(now time.Time) uint64 {
	p.queued = false
	p.id++
	p.at = now
	return p.id
}

func (p *heartbeat) receive(id uint64, now time.Time) {
	if id != p.id || p.at.IsZero() {
		return
	}
	sample := now.Sub(p.at)
	if p.srtt == 0 {
		p.srtt = sample
	} else {
		p.srtt += (sample - p.srtt) / 8
	}
	p.at = time.Time{}
}

// bindingState 描述本次绑定的写入进度。跨链路的排空请求由 Engine.drainReason 保存。
type bindingState uint8

const (
	bindingReplaying bindingState = iota
	bindingDoneQueued
	bindingWritingDone
	bindingWaitingDone
	bindingActive
	bindingCloseQueued
	bindingCloseSent
	// 本端 DONE 已写出时可以直接关闭。对端仍可能在收到 CLOSE 前完成恢复并发送新 DATA。
	bindingCloseQueuedAfterDone
	bindingCloseSentAfterDone
)

// 本轮补发已全部入队。若没有待首发的消息，排空不必等待对端的 DONE。
func (b *activeBinding) canDrain() bool {
	e := b.engine
	return e.drainReason != 0 && (e.state == session.StateActive || e.tx.last == e.tried)
}

func (b *activeBinding) closing() bool {
	return b.state >= bindingCloseQueued
}

func (b *activeBinding) closeSent() bool {
	return b.state == bindingCloseSent || b.state == bindingCloseSentAfterDone
}

// 在 Recovering 期间，只有本端 DONE 写成功后，对端的 DONE 才能完成恢复。
func (b *activeBinding) localDone() bool {
	return b.state == bindingWaitingDone || b.state == bindingCloseQueuedAfterDone || b.state == bindingCloseSentAfterDone
}

// 写协程按顺序报告到达队首的控制帧和需要确认的写入结果。
// 零值表示会话进度有变化，timerLoop 在锁内读取最新值。
type bindingEvent struct {
	head    *wire.Control
	written wire.Kind
}

// wake 只通知重新检查会话。队列中已有事件时，下一次处理一定能看到这次变化。
func (b *activeBinding) wake() {
	select {
	case b.events <- bindingEvent{}:
	default:
	}
}

// 所有控制帧都由 timerLoop 投递，与 DATA 共用一个 FIFO。
func (b *activeBinding) queueControl(f wire.Control) {
	b.writeCh <- outbound{control: &f}
}

// 补发 DATA 在提交绑定时就已全部入队。回调完成后，DONE 可以直接排在它们后面。
func (b *activeBinding) advanceReplay() {
	e := b.engine
	if b.state == bindingReplaying && e.rx.handled == e.committedPeerTried {
		b.state = bindingDoneQueued
		b.queueControl(wire.Control{Kind: wire.ResumeDone, Epoch: b.epoch})
	}
	if !b.localDone() || !b.peerDone {
		return
	}
	// 关闭期间迟到的对端 DONE 只放行接收，不重开写队列。
	if !b.closing() {
		if e.tx.floor > e.tried {
			e.terminate(session.CursorMismatch)
			return
		}
		b.queueRange(e.tried, e.tx.last)
		b.state = bindingActive
	}
	e.replayPending = false
	e.transition(session.StateActive, nil)
}

// 正常排空等已提交的 DONE 写完。强制关闭跳过积压帧，对端已发 CLOSE 时只需应答。
func (b *activeBinding) advanceClose() {
	if b.closing() {
		return
	}
	if b.engine.state == session.StateClosed {
		if b.peerClose != 0 {
			return
		}
	} else if b.state == bindingDoneQueued || b.state == bindingWritingDone {
		return
	}
	if b.state == bindingWaitingDone {
		b.state = bindingCloseQueuedAfterDone
	} else {
		b.state = bindingCloseQueued
	}
	b.queueControl(wire.Control{Kind: wire.Close})
}

// 队首通知是本端开始写控制帧的时点。此时才允许对应的应答，并取得最新 ACK。
func (b *activeBinding) onWriteHead(f *wire.Control, now time.Time) bool {
	e := b.engine
	if f.Kind == wire.ReadyOK {
		return true // 使用候选握手时冻结的 ACK
	}
	f.Ack = e.rx.received
	if e.state == session.StateClosed {
		if f.Kind == wire.Close && b.peerClose == 0 {
			f.Reason = e.reason
			return true
		}
		return f.Kind == wire.CloseOK
	}
	switch f.Kind {
	case wire.ResumeDone:
		b.state = bindingWritingDone
	case wire.Close:
		f.Reason = e.drainReason
		b.unbindAt = now.Add(idleTimeout)
		if b.state == bindingCloseQueuedAfterDone {
			b.state = bindingCloseSentAfterDone
		} else {
			b.state = bindingCloseSent
		}
	case wire.Ping:
		f.PingID = b.probe.start(now)
	}
	return true
}

// 清空队列前在锁内保存补发进度，释放锁后再写日志。
func (b *activeBinding) resumeTimeoutFields() []any {
	e := b.engine
	return []any{
		"sid", hex.EncodeToString(e.id[:]), "epoch", b.epoch, "timeout", resumeTimeout,
		"sent", b.sent, "acked", e.ack, "replay_end", e.tried,
		"received", e.rx.received, "handled", e.rx.handled, "peer_replay_end", e.committedPeerTried,
		"local_done", b.localDone(), "peer_done", b.peerDone,
	}
}

// timerLoop 统一处理写进度、对端探测、会话变化和截止时间。事件立即唤醒循环，
// 只有定时心跳与超时依赖时钟。整个循环都不等待网络 I/O。
func (b *activeBinding) timerLoop(local wire.Control, started chan struct{}) {
	if local.Kind == wire.ReadyOK {
		b.queueControl(local)
	}
	close(started)

	e := b.engine
	nextPing := time.Now().Add(probeInterval)
	t := time.NewTimer(probeInterval)
	defer t.Stop()
	pings := b.pings
	pongs, replied := 0, false
	b.wake()
	for {
		var event bindingEvent
		var ping bool
		var id uint64
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		case event = <-b.events:
		case id = <-pings:
			ping = true
		}

		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		if head := event.head; head != nil {
			if head.Kind == wire.Pong {
				pongs--
			}
			b.writeReady <- b.onWriteHead(head, now)
		}
		if event.written == wire.ResumeDone && b.state == bindingWritingDone {
			b.state = bindingWaitingDone
		}
		resumeBy := e.lifecycle.activeSince.Add(resumeTimeout)
		if e.state == session.StateRecovering {
			if !resumeBy.After(now) {
				logger, fields := e.logger, b.resumeTimeoutFields()
				e.terminate(session.SessionGone)
				e.mu.Unlock()
				logger.Warn("session resume timeout", fields...)
				continue
			}
			b.advanceReplay()
		}

		next := b.unbindAt
		if !next.After(now) {
			e.unbind(b, context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		if e.state == session.StateRecovering && resumeBy.Before(next) {
			next = resumeBy
		}
		pings = b.pings
		if e.state == session.StateClosed || b.canDrain() {
			b.advanceClose()
			// 同时关闭时，CLOSE_OK 排在本端 CLOSE 之后。
			if !replied && b.peerClose != 0 && (b.closing() || e.state == session.StateClosed) {
				b.queueControl(wire.Control{Kind: wire.CloseOK})
				replied = true
			}
		} else {
			if ping {
				b.queueControl(wire.Control{Kind: wire.Pong, PingID: id})
				pongs++
			}
			if pongs == e.sendLimit {
				pings = nil // 暂停接收探测，仍可处理写进度和关闭
			}
			if !nextPing.After(now) {
				if !b.probe.queued {
					b.probe.queued = true
					b.queueControl(wire.Control{Kind: wire.Ping})
				}
				nextPing = now.Add(probeInterval)
			}
			if nextPing.Before(next) {
				next = nextPing
			}
		}
		e.mu.Unlock()
		t.Reset(time.Until(next))
	}
}
