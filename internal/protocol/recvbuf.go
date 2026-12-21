package protocol

import (
	"context"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// recvBuffer 在更换链路时保留两个水位。消息入队即推进 received，
// 只有 OnMessage 成功返回才推进 handled。所有可变字段均由 Engine.mu 保护。
type recvBuffer struct {
	ring              []wire.Received // 按消息序号循环使用的接收槽位
	received, handled uint64          // 分别决定累计 ACK 和 RESUME_DONE 的发送进度
	queued            int             // 尚未出队的消息数，不含正在执行回调的消息
	bytes             uint64          // 队列中各载荷切片的容量之和，单位为字节
	changed           notification    // 新消息入队或会话关闭时唤醒读取方
}

func newRecvBuffer(l session.Limits) recvBuffer {
	return recvBuffer{ring: make([]wire.Received, l.ReceiveMessages)}
}

func (rx *recvBuffer) slot(seq uint64) uint64 { return (seq - 1) % uint64(len(rx.ring)) }

func (rx *recvBuffer) append(m wire.Received) {
	rx.ring[rx.slot(m.Seq)] = m
	rx.received = m.Seq
	rx.queued++
	rx.bytes += uint64(cap(m.Payload))
	rx.changed.wake()
}

// pop 从最早未出队的序号开始填充 dst。出队即释放槽位，处理进度由回调更新。
func (rx *recvBuffer) pop(dst []wire.Received) int {
	n := min(len(dst), rx.queued)
	for i := range n {
		slot := rx.slot(rx.received - uint64(rx.queued) + 1)
		// Decode 返回的载荷由队列独占，出队时将所有权转交给消费方。
		dst[i] = rx.ring[slot]
		rx.bytes -= uint64(cap(dst[i].Payload))
		rx.ring[slot] = wire.Received{}
		rx.queued--
	}
	return n
}

func (rx *recvBuffer) discard() {
	rx.ring, rx.bytes, rx.queued = nil, 0, 0
}

// Recv 等待并取出下一条消息。会话关闭且队列已空时返回关闭原因。
func (e *Engine) Recv(ctx context.Context) (wire.Received, error) {
	var dst [1]wire.Received
	_, err := e.RecvBatch(ctx, dst[:])
	return dst[0], err
}

// RecvBatch 只等待第一条消息，随后按序取出当前可用的消息，最多取 len(dst) 条。
// 对端正常关闭时，先交付队列里保留的消息，再报告关闭原因。
func (e *Engine) RecvBatch(ctx context.Context, dst []wire.Received) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if e.rx.queued != 0 {
			break
		}
		if e.state == session.StateClosed {
			return 0, e.reason
		}
		ch := e.rx.changed.watch()
		e.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	n := e.rx.pop(dst)
	if e.state == session.StateClosed && e.rx.queued == 0 {
		e.rx.ring = nil
	}
	return n, nil
}

// ReleaseReceived 在事件分派器退出时释放接收队列。
// 若首次握手在分派器交付前就已结束，也要释放该队列。
func (e *Engine) ReleaseReceived() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rx.discard()
}
