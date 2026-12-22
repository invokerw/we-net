package protocol

import (
	"context"
	"fmt"
	"time"

	"github.com/invokerw/we-net/session"
)

// lifecycle 随逻辑会话存续，由 Engine.mu 保护。换链时只更新时间和状态，保留原上下文。
type lifecycle struct {
	ctx                  context.Context         // 首次调用 Lifetime 时创建，供回调和后台重连共用
	cancel               context.CancelCauseFunc // 逻辑会话关闭时传递最终原因
	activeSince, offline time.Time               // 最近一次绑定的生效时间、本轮离线的起始时间
	changed              notification            // 唤醒等待状态变化的调用方
}

// transition 在持有 e.mu 时切换状态，并通知等待者、会话注册表和事件分派器。
// 同一轮恢复中，反复预留链路不重算离线宽限期，补发完成也不重算在线时长。
func (e *Engine) transition(to session.State, cause error) {
	from := e.state
	if from == to {
		return
	}
	l := &e.lifecycle
	e.state = to
	switch to {
	case session.StateActive, session.StateRecovering:
		if from != session.StateRecovering {
			l.activeSince, l.offline = time.Now(), time.Time{}
		}
	case session.StateDetached, session.StateResuming:
		if l.offline.IsZero() {
			l.offline = time.Now()
		}
	default:
		l.offline = time.Time{}
	}
	if to == session.StateClosed && l.cancel != nil {
		e.cancelLifetime()
	}
	l.changed.wake()
	if e.changes != nil {
		e.changes.mark(e)
	}
	if e.events != nil {
		e.events.publish(from, to, cause)
	}
	if to == session.StateClosed {
		e.changes, e.events = nil, nil
	}
}

// Status 将会话状态和对应的时间、通知通道保存在同一份快照中。
type Status struct {
	State                session.State
	Reason               session.Reason  // 仅在 StateClosed 时有效
	ActiveSince, Offline time.Time       // ActiveSince 在断线后保留，Offline 在重新绑定后归零
	Changed              <-chan struct{} // 状态改变时关闭，收到通知后需重新获取快照
}

// Status 返回会话生命周期快照，并订阅下一次状态变化。
// StateClosed 是终态，调用方应直接退出等待循环。
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Status{State: e.state, Reason: e.reason, ActiveSince: e.lifecycle.activeSince, Offline: e.lifecycle.offline, Changed: e.lifecycle.changed.watch()}
}

// Stop 立即结束逻辑会话，丢弃队列中尚未处理的消息。需要等待链路协程退出时用 End。
func (e *Engine) Stop(reason session.Reason) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.terminate(reason)
}

// beginDrain 固定发送队列的末尾。写协程写完最后一条 DATA 后发出 CLOSE。
func (e *Engine) beginDrain(reason session.Reason) {
	e.drainReason = reason
	e.tx.changed.wake()
	if e.active != nil {
		wake(e.active.writer)
	} else if reason == session.Shutdown || e.tx.ack == e.tx.last {
		e.terminate(reason)
	}
}

// waitDrain 等待 CLOSE_OK 或会话终止。普通 ACK 只释放历史，不能完成关闭握手。
func (e *Engine) waitDrain(ctx context.Context, last uint64, mayYield bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for e.state != session.StateClosed {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 已尝试写出的消息可直接补发。首次写出可能依赖当前回调返回后才能交换 DONE。
		if mayYield && last > e.tx.tried && (e.state == session.StateDetached || e.state == session.StateResuming ||
			(e.state == session.StateRecovering && e.rx.handled < e.active.peerReplayEnd)) {
			return session.ErrWouldBlock
		}
		changed := e.lifecycle.changed.watch()
		e.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	if e.tx.ack < last || e.reason == session.ProtocolError {
		return e.reason
	}
	return nil
}

// Freeze 在停服时禁止新消息入队，返回最后一条已入队消息的序号，供 Drain 使用。
// 若没有活动链路，或排空期间链路断开，会话立即结束，不再尝试恢复。
func (e *Engine) Freeze() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.beginDrain(session.Shutdown)
	return e.tx.last
}

// Drain 等待对端通过 CLOSE_OK 确认到 Freeze 返回的 last。
// ctx 只限制排空时间。即使等待失败，仍以 Shutdown 结束会话并等待链路退出。
// 返回值来自 End，不能据此判断对端是否确认了全部消息。
func (e *Engine) Drain(ctx context.Context, last uint64) error {
	_ = e.waitDrain(ctx, last, false)
	// 即使调用方等待排空的时间已用尽，也要给写协程留出发送 CLOSE 的时间。
	// 立即关闭套接字会让对端收不到停服通知。
	return e.End(context.Background(), session.Shutdown)
}

// Lifetime 返回的上下文在逻辑会话关闭时取消。即使重连正阻塞在拨号或退避阶段，
// 业务层调用 Close 关闭会话时也会取消该上下文。
func (e *Engine) Lifetime() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	l := &e.lifecycle
	if l.ctx == nil {
		l.ctx, l.cancel = context.WithCancelCause(context.Background())
		if e.state == session.StateClosed {
			e.cancelLifetime()
		}
	}
	return l.ctx
}

// cancelLifetime 为每个会话生成独立的取消原因，让 WaitForClose 能识别本次关闭。
func (e *Engine) cancelLifetime() {
	e.lifecycle.cancel(fmt.Errorf("session %x: %w", e.id, e.reason))
}

// WaitForClose 等待关闭流程结束。即使本次关闭取消了业务回调的上下文，
// 该回调仍可等待关闭完成，原有截止时间依然有效。
func (e *Engine) WaitForClose(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	if context.Cause(ctx) != context.Cause(e.Lifetime()) {
		return ctx.Err()
	}
	if deadline, ok := ctx.Deadline(); ok {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case <-done:
			return nil
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
	<-done
	return nil
}
