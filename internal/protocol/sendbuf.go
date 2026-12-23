package protocol

import (
	"context"
	"errors"
	"math"

	"github.com/invokerw/we-net/session"
)

var errInvalidSeq = errors.New("protocol: invalid sequence number")

// sendEntry 入队后保持只读。历史和当前链路的写请求共享同一份原始载荷。
type sendEntry struct {
	seq     uint64
	payload []byte
}

// sendBuffer 只保存最近入队且尚未确认的 DATA，由 Engine.mu 保护。
// ring 覆盖 (floor, last]。入队就可能淘汰尚未写出的消息，因此 floor 可超过 tried。
type sendBuffer struct {
	ring        []*sendEntry
	last, floor uint64
	bytes       uint64
}

func newSendBuffer(l session.Limits) sendBuffer {
	history := l.ReplayMessages
	if history == 0 {
		history = l.SendMessages
	}
	return sendBuffer{ring: make([]*sendEntry, history)}
}

func (tx *sendBuffer) slot(seq uint64) uint64 { return (seq - 1) % uint64(len(tx.ring)) }

func (tx *sendBuffer) lookup(seq uint64) *sendEntry {
	if seq <= tx.floor || seq > tx.last {
		return nil
	}
	return tx.ring[tx.slot(seq)]
}

// append 返回新消息及被覆盖的旧消息。覆盖历史不会修改已交给写协程的条目。
func (tx *sendBuffer) append(payload []byte) (item, evicted *sendEntry) {
	tx.last++
	slot := tx.slot(tx.last)
	evicted = tx.ring[slot]
	if evicted != nil {
		tx.floor = evicted.seq
		tx.bytes -= uint64(len(evicted.payload))
	}
	item = &sendEntry{seq: tx.last, payload: make([]byte, len(payload))}
	copy(item.payload, payload)
	tx.ring[slot] = item
	tx.bytes += uint64(len(payload))
	return item, evicted
}

func (tx *sendBuffer) discard() {
	tx.ring, tx.floor, tx.bytes = nil, tx.last, 0
}

// releaseThrough 释放历史中序号不超过 seq 的条目，已覆盖的部分无需处理。
func (tx *sendBuffer) releaseThrough(seq uint64) {
	for tx.floor < seq {
		tx.floor++
		slot := tx.slot(tx.floor)
		tx.bytes -= uint64(len(tx.ring[slot].payload))
		tx.ring[slot] = nil
	}
}

// Send 复制消息并分配序号，在线时同时交给当前链路。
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

// enqueue 在同一把锁下检查整批容量、更新历史并提交写请求。
// 离线及补发期间只追加历史，不能阻塞负责推进恢复的业务回调。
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
	b := e.active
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
		if len(msgs) > e.sendLimit {
			return 0, session.ErrTooLarge
		}
		if uint64(len(msgs)) > math.MaxUint64-e.tx.last {
			return 0, errInvalidSeq
		}
		// 在旧链路上等待空位的调用不能跨链路提交。
		if b != e.active {
			return 0, session.ErrWouldBlock
		}
		if len(msgs) <= e.sendLimit-int(e.tx.last-e.tried) {
			break
		}
		if !wait || e.state != session.StateActive {
			return 0, session.ErrWouldBlock
		}
		changed := e.sendChanged.watch()
		e.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
		}
		e.mu.Lock()
	}
	first := e.tx.last + 1
	for _, payload := range msgs {
		item, evicted := e.tx.append(payload)
		if b != nil {
			b.enqueue(item, evicted)
		}
	}
	return first, nil
}
