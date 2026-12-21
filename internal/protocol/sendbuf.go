package protocol

import (
	"context"
	"errors"
	"math"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

var errInvalidSeq = errors.New("protocol: invalid sequence number")

// sendEntry 从首次入队到最后一次补发共用同一份载荷，首次编码成功后改用帧体。
type sendEntry struct {
	seq                 uint64        // 消息编号后序号不再改变
	payload             []byte        // 入队时复制的原始载荷，帧体就绪后清空
	body                wire.DataBody // 可跨链路复用的帧体，不含每次发送时的 ACK
	prepared, preparing bool          // 帧体是否就绪、是否有写协程正在锁外编码
	stored              int           // 当前计入发送缓冲区的字节数
	refs                int           // 环形队列的槽位和每个使用该条目的写协程各持有一个引用
}

// sendBuffer 按首次写出进度划分两个互不重叠的环形队列，由 Engine.mu 保护。
// last 是最后入队的序号，tried 是最后尝试写出的序号，ack 是对端累计确认的序号。
// floor 是已移出历史的最大序号。淘汰未确认消息时，floor 可以超过 ack。
type sendBuffer struct {
	pending, replay         []*sendEntry // 待发区间 (tried, last] 和重放区间 (floor, tried]
	last, tried, ack, floor uint64       // 始终满足 ack ≤ floor ≤ tried ≤ last
	bytes                   uint64       // 包括正在退出的写协程仍持有的载荷
	changed, ackChanged     notification // 分别唤醒等待入队和等待对端确认的调用方
}

func newSendBuffer(l session.Limits) sendBuffer {
	history := l.ReplayMessages
	if history == 0 {
		history = l.SendMessages
	}
	return sendBuffer{
		pending: make([]*sendEntry, l.SendMessages),
		replay:  make([]*sendEntry, history),
	}
}

func (tx *sendBuffer) lookup(seq uint64) *sendEntry {
	ring := tx.pending
	if seq <= tx.tried {
		ring = tx.replay
	}
	return ring[(seq-1)%uint64(len(ring))]
}

// 首次写出前先把条目引用从待发队列移到重放队列。
// 即使 WriteData 返回错误，对端也可能已收到并确认该 DATA。
func (tx *sendBuffer) startWrite(item *sendEntry) {
	if tx.tried-tx.floor == uint64(len(tx.replay)) {
		tx.discardThrough(tx.floor + 1)
	}
	tx.pending[(item.seq-1)%uint64(len(tx.pending))] = nil
	tx.replay[(item.seq-1)%uint64(len(tx.replay))] = item
	tx.tried = item.seq
	tx.changed.wake()
}

func (tx *sendBuffer) discard() {
	for _, ring := range [][]*sendEntry{tx.pending, tx.replay} {
		for _, item := range ring {
			if item != nil {
				tx.releaseEntry(item)
			}
		}
	}
	tx.pending, tx.replay = nil, nil
}

// releaseEntry 仅在最后一个引用释放时扣减字节数，确保写协程仍持有的载荷计入内存占用。
func (tx *sendBuffer) releaseEntry(item *sendEntry) {
	item.refs--
	if item.refs == 0 {
		tx.bytes -= uint64(item.stored)
	}
}

// discardThrough 移除序号不大于 end 的历史条目。确认和容量淘汰共用此操作。
func (tx *sendBuffer) discardThrough(end uint64) {
	for tx.floor < end {
		tx.floor++
		slot := (tx.floor - 1) % uint64(len(tx.replay))
		tx.releaseEntry(tx.replay[slot])
		tx.replay[slot] = nil
	}
}

// acknowledge 只接受前进的累计确认，释放已确认的历史并唤醒等待者。
func (tx *sendBuffer) acknowledge(ack uint64) {
	if ack <= tx.ack {
		return
	}
	tx.ack = ack
	tx.discardThrough(ack)
	tx.ackChanged.wake()
}

// appendBatch 先检查整批容量，再复制载荷并连续编号。返回 false 时队列保持不变。
func (tx *sendBuffer) appendBatch(msgs [][]byte) bool {
	if len(msgs) > len(tx.pending)-int(tx.last-tx.tried) {
		return false
	}
	for _, m := range msgs {
		owned := make([]byte, len(m))
		copy(owned, m)
		tx.last++
		tx.pending[(tx.last-1)%uint64(len(tx.pending))] = &sendEntry{seq: tx.last, payload: owned, stored: len(m), refs: 1}
		tx.bytes += uint64(len(m))
	}
	return true
}

// Send 将消息复制到待发队列，成功时返回消息序号，可供 WaitAck 使用。
func (e *Engine) Send(ctx context.Context, payload []byte) (uint64, error) {
	return e.enqueue(ctx, [][]byte{payload}, true)
}

// TrySend 尝试立即入队，队列已满时返回 session.ErrWouldBlock。
func (e *Engine) TrySend(payload []byte) (uint64, error) {
	return e.enqueue(context.Background(), [][]byte{payload}, false)
}

// SendBatch 将整批消息按序入队，成功时返回首条消息的序号。空批次返回 0。
func (e *Engine) SendBatch(ctx context.Context, msgs [][]byte) (uint64, error) {
	return e.enqueue(ctx, msgs, true)
}

// enqueue 只在 wait 为 true 且会话处于 StateActive 时等待空位。
// 离线和补发期间仍可直接入队，但不能阻塞负责推进恢复的业务回调。
func (e *Engine) enqueue(ctx context.Context, msgs [][]byte, wait bool) (uint64, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	for _, payload := range msgs {
		if len(payload) > e.codec.MaxPlain() {
			return 0, session.ErrTooLarge
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	binding := e.active
	for {
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		if e.drainReason != 0 {
			return 0, e.drainReason
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(msgs) > len(e.tx.pending) {
			return 0, session.ErrTooLarge
		}
		if uint64(len(msgs)) > math.MaxUint64-e.tx.last {
			return 0, errInvalidSeq
		}
		// 发送方在旧链路上等待空位时若发生断线，即使唤醒前已重连成功，
		// 也不能在新链路上直接将消息入队。
		if binding != e.active {
			return 0, session.ErrWouldBlock
		}
		if e.tx.appendBatch(msgs) {
			break
		}
		if !wait || e.state != session.StateActive {
			return 0, session.ErrWouldBlock
		}
		local := e.tx.changed.watch()
		e.mu.Unlock()
		select {
		case <-local:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	if e.active != nil {
		wake(e.active.writer)
	}
	return e.tx.last - uint64(len(msgs)) + 1, nil
}

// WaitAck 等待对端确认已连续接收到序号 seq，断线重连后继续等待。
// seq 必须是本端已分配的非零序号。确认只表示消息已入队，业务回调可能尚未完成。
func (e *Engine) WaitAck(ctx context.Context, seq uint64) error {
	return e.waitAck(ctx, seq, false)
}

// waitAck 在 mayYield 为 true 时同时关注链路变化。若继续等待可能阻塞补发，
// 则返回 session.ErrWouldBlock，让 Close 改由后台协程等待。
func (e *Engine) waitAck(ctx context.Context, seq uint64, mayYield bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if seq == 0 || seq > e.tx.last {
		return errInvalidSeq
	}
	for seq > e.tx.ack {
		if e.state == session.StateClosed {
			return e.reason
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Close 等待 ACK 时若断线，尚未首次写出的消息可能要等 RESUME_DONE 交换完成后才能发送。
		// 已尝试写出的消息可独立于业务回调进行补发，因此可以继续等待它们的 ACK。
		var changed <-chan struct{}
		if mayYield && seq > e.tx.tried {
			if e.state == session.StateDetached || e.state == session.StateResuming ||
				(e.state == session.StateRecovering && e.rx.handled < e.active.peerReplayEnd) {
				return session.ErrWouldBlock
			}
			changed = e.lifecycle.changed.watch()
		}
		ch := e.tx.ackChanged.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-changed:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	return nil
}
