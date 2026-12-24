package protocol

import (
	"context"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

const (
	probeInterval = 5 * time.Second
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
	bindingActive bindingState = iota
	bindingCloseQueued
	bindingCloseSent
)

// wake 只通知重新检查会话。队列中已有事件时，下一次处理一定能看到这次变化。
func (b *activeBinding) wake() {
	select {
	case b.events <- nil:
	default:
	}
}

// 所有控制帧都由 timerLoop 投递，与 DATA 共用一个 FIFO。
func (b *activeBinding) queueControl(f wire.Control) {
	b.writeCh <- outbound{control: &f}
}

// 队首通知是本端开始写控制帧的时点。此时才允许对应的应答，并取得最新 ACK。
func (b *activeBinding) onWriteHead(f *wire.Control, now time.Time) bool {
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
		b.unbindAt = now.Add(idleTimeout)
		b.state = bindingCloseSent
	case wire.Ping:
		f.PingID = b.probe.start(now)
	}
	return true
}

// timerLoop 统一处理写进度、对端探测、会话变化和截止时间。事件立即唤醒循环，
// 只有定时心跳与超时依赖时钟。整个循环都不等待网络 I/O。
func (b *activeBinding) timerLoop() {
	e := b.engine
	nextPing := time.Now().Add(probeInterval)
	t := time.NewTimer(probeInterval)
	defer t.Stop()
	pings := b.pings
	pongs, replied := 0, false
	b.wake()
	for {
		var head *wire.Control
		var ping bool
		var id uint64
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		case head = <-b.events:
		case id = <-pings:
			ping = true
		}

		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		if head != nil {
			if head.Kind == wire.Pong {
				pongs--
			}
			b.writeReady <- b.onWriteHead(head, now)
		}
		next := b.unbindAt
		if !next.After(now) {
			e.unbind(b, context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		pings = b.pings
		if e.state == session.StateClosed || e.drainReason != 0 {
			if b.state == bindingActive && (e.state != session.StateClosed || b.peerClose == 0) {
				b.state = bindingCloseQueued
				b.queueControl(wire.Control{Kind: wire.Close})
			}
			// 同时关闭时，CLOSE_OK 排在本端 CLOSE 之后。
			if !replied && b.peerClose != 0 {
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
