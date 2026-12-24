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

// 关闭或排空时立即重查状态。所有 Reset 都在 Engine.mu 下执行，避免覆盖唤醒。
func (b *activeBinding) wake() {
	b.timer.Reset(0)
}

// timerLoop 负责心跳、关闭帧入队和超时。每条链路最多排入一次 CLOSE 和 CLOSE_OK。
func (b *activeBinding) timerLoop() {
	e := b.engine
	nextPing := time.Now().Add(probeInterval)
	defer b.timer.Stop()
	var closeQueued, replied bool
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-b.timer.C:
		}

		e.mu.Lock()
		if e.active != b {
			e.mu.Unlock()
			return
		}
		now := time.Now()
		next := b.unbindAt
		if !next.After(now) {
			e.unbind(context.DeadlineExceeded)
			e.mu.Unlock()
			b.stop()
			return
		}
		if e.state == session.StateClosed || e.drainReason != 0 {
			if !closeQueued && (e.state != session.StateClosed || b.peerClose == 0) {
				b.queueControl(wire.Control{Kind: wire.Close})
				closeQueued = true
			}
			// 同时关闭时，CLOSE_OK 排在本端 CLOSE 之后。
			if !replied && b.peerClose != 0 {
				b.queueControl(wire.Control{Kind: wire.CloseOK})
				replied = true
			}
		} else {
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
		b.timer.Reset(time.Until(next))
		e.mu.Unlock()
	}
}
