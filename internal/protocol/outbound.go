package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// 写协程持有已准备好的条目，直到 WriteData 返回。期间收到 ACK 也不能提前释放。
// 准备工作在锁外进行，期间同样持有条目引用。
type outbound struct {
	control        wire.Control // Kind 非零时，本轮只发送控制帧
	item           *sendEntry   // 本轮需要编码或写出的消息
	ack            uint64       // 本次 DATA 捎带的累计确认序号
	prepare, retry bool         // 是否仅准备帧体、是否重发已尝试写出的消息
}

// nextWrite 优先选择控制帧，补发期间只允许写到 replayEnd。所有出站帧都捎带当前接收进度。
// 返回空任务且绑定有效时，写协程等待唤醒。绑定已失效时，写协程直接退出。
func (e *Engine) nextWrite(b *activeBinding) (outbound, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active != b {
		return outbound{}, false
	}
	if ctrl := b.nextControl(); ctrl.Kind != 0 {
		ctrl.Ack = e.rx.received
		return outbound{control: ctrl}, true
	}
	if b.closeSent || b.sent == e.tx.last || (e.state == session.StateRecovering && b.sent >= b.replayEnd) {
		return outbound{}, true
	}
	seq := b.sent + 1
	item := e.tx.lookup(seq)
	if item.preparing {
		return outbound{}, true
	}
	if !item.prepared {
		item.refs++
		item.preparing = true
		return outbound{item: item, prepare: true}, true
	}
	item.refs++
	retry := seq <= e.tx.tried
	if !retry {
		e.tx.startWrite(item)
	}
	b.sent = seq
	return outbound{item: item, ack: e.rx.received, retry: retry}, true
}

// nextControl 选取下一帧控制消息。发送 RESUME_DONE 前，本端须已写完补发区间，
// 且业务回调已成功处理到对端的补发截止序号。
func (b *activeBinding) nextControl() wire.Control {
	e := b.engine
	switch {
	case b.peerClose != 0 && (b.closeSent || e.state == session.StateClosed):
		return wire.Control{Kind: wire.CloseOK}
	case b.closeSent:
		return wire.Control{}
	case e.state == session.StateClosed:
		b.closeSent = true
		return wire.Control{Kind: wire.Close, Reason: e.reason}
	case e.state == session.StateRecovering && !b.localDone && b.sent == b.replayEnd && e.rx.handled == b.peerReplayEnd:
		b.writingDone = true
		return wire.Control{Kind: wire.ResumeDone, Epoch: b.epoch}
	}
	select {
	case id := <-b.pong:
		return wire.Control{Kind: wire.Pong, PingID: id}
	default:
	}
	// 只有串行写协程能在最后一次 WriteData 返回后选取 CLOSE。
	// 标记必须先于 I/O 提交，对端的 CLOSE_OK 可能比 WriteControl 返回得更早。
	if e.drainReason != 0 && b.sent == e.tx.last {
		b.closeSent = true
		b.unbindAt = time.Now().Add(idleTimeout)
		return wire.Control{Kind: wire.Close, Reason: e.drainReason}
	}
	if b.pingPending {
		b.pingPending = false
		b.pingID++
		b.pingAt = time.Now()
		return wire.Control{Kind: wire.Ping, PingID: b.pingID}
	}
	return wire.Control{}
}

// prepare 在锁外编码，重新加锁后只为当前绑定仍需发送的消息保存帧体。
// 若期间发生换链，唤醒新写协程重新检查该条目。
func (e *Engine) prepare(b *activeBinding, job outbound) {
	item := job.item
	body, err := e.codec.EncodeBody(item.payload)
	e.mu.Lock()
	defer e.mu.Unlock()
	item.preparing = false
	if e.active == b && e.state != session.StateClosed && item.seq > e.tx.ack {
		if err != nil {
			e.terminate(session.ProtocolError)
		} else {
			// 更新内存统计
			e.tx.bytes -= uint64(item.stored - body.StoredBytes())
			item.body, item.stored, item.prepared = body, body.StoredBytes(), true
			item.payload = nil
		}
	}
	e.tx.releaseEntry(item)
	if e.active != nil && e.active != b {
		wake(e.active.writer)
	}
}

// 即使链路已被接管，原写协程也必须释放持有的条目引用。
// 只有当前绑定才能把成功写入的消息计入会话统计。
func (e *Engine) finishWrite(b *activeBinding, job outbound, err error) {
	e.mu.Lock()
	if err == nil && e.active == b && e.state != session.StateClosed {
		e.stats.Sent++
		if job.retry {
			e.stats.Retransmits++
		}
	}
	e.tx.releaseEntry(job.item)
	e.mu.Unlock()
}
