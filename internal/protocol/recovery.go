package protocol

import (
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// Cursors 是链路绑定握手使用的双向游标快照，各字段取自同一时刻。
// TxLast、TxTried、TxAck 分别是本端已入队、已尝试写出、已获确认的最大序号。
// Rx 是本端已连续接收入队的最大序号，恢复时对端从 Rx+1 开始补发。
type Cursors struct{ TxLast, TxTried, TxAck, Rx uint64 }

// Cursors 在同一把锁下读取收发进度，避免握手时混用不同时刻的游标。
func (e *Engine) Cursors() Cursors {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Cursors{e.tx.last, e.tx.tried, e.tx.ack, e.rx.received}
}

// Reserve 先用同一份快照校验双向游标，再隔离旧链路。
// 即使 READY_OK 丢失，对端也可能已提交绑定。因此，候选连接失败或补发中断时，
// 仍须保留已承诺补发的消息和截止序号。
func (e *Engine) Reserve(peer wire.Control) (Cursors, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return Cursors{}, e.reason
	}
	if e.drainReason == session.Shutdown {
		return Cursors{}, session.Shutdown
	}
	if e.state == session.StateResuming {
		return Cursors{}, session.Busy
	}
	// 补发中断时，即使只有前几条消息进入本端接收队列，
	// 对端仍须保证能补发到上次提交的截止序号。
	if peer.Ack < e.tx.floor || peer.Ack > e.tx.tried ||
		peer.TxAck > e.rx.received || peer.TxTried < max(e.rx.received, e.committedPeerTried) {
		return Cursors{}, session.CursorMismatch
	}
	if b := e.active; b != nil {
		e.unbind(b, net.ErrClosed)
		go b.stop()
		if e.state == session.StateClosed {
			// 解绑可能使已经排空的会话完成关闭，不再预留新绑定。
			return Cursors{}, session.SessionGone
		}
	}
	// 双方都完成 DONE 交换之前，新消息不能首次写出。
	// 候选连接失败、收到部分 ACK 或补发中断时，tried 都保持不变。
	e.reservedRx, e.reservedPeerEnd = peer.Ack, peer.TxTried
	e.replayPending = true
	e.transition(session.StateResuming, nil)
	return Cursors{e.tx.last, e.tx.tried, e.tx.ack, e.rx.received}, nil
}

// detach 保留双方的收发进度，并唤醒在旧链路上等待发送空位的调用方。
func (e *Engine) detach(cause error) {
	e.transition(session.StateDetached, cause)
	e.tx.changed.wake()
}

// Abandon 释放尚未提交的候选绑定，不确认任何数据。
func (e *Engine) Abandon(cause error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateOpening || e.state == session.StateResuming {
		e.detach(cause)
	}
}

// Ready 报告已连续入队的最后一条 DATA 的序号，以及恢复时冻结的补发截止序号。
func (e *Engine) Ready(kind wire.Kind, epoch uint64) wire.Control {
	e.mu.Lock()
	defer e.mu.Unlock()
	f := wire.Control{Kind: kind, Epoch: epoch, Ack: e.rx.received}
	if e.state == session.StateResuming {
		f.ReplayEnd = e.tx.tried
	}
	return f
}

// Commit 使对端游标生效。此时客户端已发送 READY。
// 服务端必须先写出 READY_OK，再发送 DATA。
func (e *Engine) Commit(link ActiveLink, peer, local wire.Control, deadline time.Time) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state == session.StateClosed {
		return e.reason
	}
	if e.active != nil {
		return session.Busy
	}
	if link == nil {
		return errors.New("protocol: nil active link")
	}
	peerRx := peer.Ack
	if peerRx > e.tx.tried || peerRx < e.tx.floor {
		return session.CursorMismatch
	}
	switch e.state {
	case session.StateResuming:
		if peerRx != e.reservedRx {
			return session.CursorMismatch
		}
		if peer.Epoch <= 1 || peer.ReplayEnd != e.reservedPeerEnd {
			return session.ProtocolError
		}
	case session.StateDetached:
		if e.replayPending {
			return session.CursorMismatch
		}
	}
	e.tx.acknowledge(peerRx)
	b := newActiveBinding(e, link, peerRx, e.tx.tried)
	b.epoch = peer.Epoch
	if local.Kind == wire.ReadyOK {
		b.first, b.firstDeadline = local, deadline
	}
	e.active = b
	if e.state == session.StateResuming {
		// 放弃的预留不能提高下一个候选连接必须满足的序号下限。
		e.committedPeerTried = peer.ReplayEnd
		b.peerReplayEnd = peer.ReplayEnd
		e.transition(session.StateRecovering, nil)
		// 唤醒因待发队列已满而阻塞的调用方，包括尚未返回的业务回调。
		e.tx.changed.wake()
	} else {
		e.transition(session.StateActive, nil)
	}
	e.running++
	go b.run()
	return nil
}

// completeResume 在同一绑定上成功写出并收到 RESUME_DONE 后，才恢复新消息的发送。
// 读写协程各自在持有 e.mu 时调用，后完成的一方负责切换状态并唤醒写协程。
func (e *Engine) completeResume(b *activeBinding) {
	if e.state == session.StateRecovering && b.localDone && b.peerDone {
		e.replayPending = false
		e.transition(session.StateActive, nil)
		wake(b.writer)
	}
}
