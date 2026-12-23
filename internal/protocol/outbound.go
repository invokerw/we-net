package protocol

import (
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// outbound 只描述一次实际写入。DATA 的帧体仅供本次写入使用。
type outbound struct {
	control wire.Control // 所有帧都使用 Kind 和 Ack
	seq     uint64
	body    wire.DataBody
	retry   bool
}

// nextWrite 等到有帧可写或绑定失效。只有本绑定的写协程推进 sent。
func (b *activeBinding) nextWrite() (outbound, bool) {
	e := b.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	for e.active == b {
		if ctrl := b.nextControl(); ctrl.Kind != 0 {
			return outbound{control: ctrl}, true
		}
		if b.closeSent || b.sent == e.tx.last || (e.state == session.StateRecovering && b.sent >= b.replayEnd) {
			e.mu.Unlock()
			select {
			case <-b.writer:
			case <-b.ctx.Done():
				e.mu.Lock()
				return outbound{}, false
			}
			e.mu.Lock()
			continue
		}

		item := e.tx.lookup(b.sent + 1)
		e.mu.Unlock()
		body, err := e.codec.EncodeBody(item.payload)
		e.mu.Lock()
		if e.active != b {
			break
		}
		if err != nil {
			e.terminate(session.ProtocolError)
			continue
		}
		// 编码期间可能收到关闭请求或心跳。优先写控制帧，此时 DATA 仍在原队列。
		if ctrl := b.nextControl(); ctrl.Kind != 0 {
			return outbound{control: ctrl}, true
		}
		retry := item.seq <= e.tx.tried
		if !retry {
			e.tx.startWrite(item)
		}
		b.sent = item.seq
		return outbound{
			control: wire.Control{Kind: wire.Data, Ack: e.rx.received},
			seq:     item.seq, body: body, retry: retry,
		}, true
	}
	return outbound{}, false
}

// nextControl 选取下一帧控制消息。发送 RESUME_DONE 前，本端须已写完补发区间，
// 且业务回调已成功处理到对端的补发截止序号。
func (b *activeBinding) nextControl() wire.Control {
	e := b.engine
	ack := e.rx.received
	switch {
	case b.first.Kind != 0:
		// READY_OK 必须最先写出，并沿用握手时的 ACK。
		first := b.first
		b.first = wire.Control{}
		return first
	case b.peerClose != 0 && (b.closeSent || e.state == session.StateClosed):
		return wire.Control{Kind: wire.CloseOK, Ack: ack}
	case b.closeSent:
		return wire.Control{}
	case e.state == session.StateClosed:
		b.closeSent = true
		return wire.Control{Kind: wire.Close, Ack: ack, Reason: e.reason}
	case e.state == session.StateRecovering && !b.localDone && b.sent == b.replayEnd && e.rx.handled == b.peerReplayEnd:
		b.writingDone = true
		return wire.Control{Kind: wire.ResumeDone, Ack: ack, Epoch: b.epoch}
	}
	select {
	case id := <-b.pong:
		return wire.Control{Kind: wire.Pong, Ack: ack, PingID: id}
	default:
	}
	// 只有串行写协程能在最后一次 WriteData 返回后选取 CLOSE。
	// 标记必须先于 I/O 提交，对端的 CLOSE_OK 可能比 WriteControl 返回得更早。
	if e.drainReason != 0 && b.sent == e.tx.last {
		b.closeSent = true
		b.unbindAt = time.Now().Add(idleTimeout)
		return wire.Control{Kind: wire.Close, Ack: ack, Reason: e.drainReason}
	}
	if b.pingPending {
		b.pingPending = false
		b.pingID++
		b.pingAt = time.Now()
		return wire.Control{Kind: wire.Ping, Ack: ack, PingID: b.pingID}
	}
	return wire.Control{}
}

// finishWrite 提交成功写入的结果，返回写协程是否应继续。
func (b *activeBinding) finishWrite(f outbound) bool {
	switch f.control.Kind {
	case wire.CloseOK:
		// KCP 可能仍在缓存应答。读协程和定时器继续等待对端应答、EOF 或关闭期限。
		return false
	case wire.Data, wire.ResumeDone:
		e := b.engine
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.active != b {
			return false
		}
		if f.control.Kind == wire.ResumeDone {
			b.writingDone, b.localDone = false, true
			e.completeResume(b)
		} else if e.state != session.StateClosed {
			e.stats.Sent++
			if f.retry {
				e.stats.Retransmits++
			}
		}
	}
	return true
}
