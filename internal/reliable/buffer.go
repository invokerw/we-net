package reliable

import (
	"errors"
	"time"
)

var ErrInvalidAck = errors.New("reliable: acknowledgment outside attempted history")

type item struct {
	payload  []byte
	accepted time.Time
}

// SendBuffer 只保留 (acked, Accepted()]。按需扩展，ACK 仅遍历被释放的前缀。
// 每个连接有自己的下一次写位置，attempted 跨连接保留。
type SendBuffer struct {
	items             []item
	acked, attempted  uint64
	bytes             int
	maxSize, maxBytes int
}

func NewSendBuffer(maxSize, maxBytes int) *SendBuffer {
	return &SendBuffer{maxSize: maxSize, maxBytes: maxBytes}
}

func (b *SendBuffer) Size() int { return len(b.items) }

func (b *SendBuffer) Bytes() int { return b.bytes }

func (b *SendBuffer) Accepted() uint64 { return b.acked + uint64(len(b.items)) }

func (b *SendBuffer) Attempted() uint64 { return b.attempted }

func (b *SendBuffer) Acked() uint64 { return b.acked }

func (b *SendBuffer) Oldest() time.Time {
	if len(b.items) == 0 {
		return time.Time{}
	}
	return b.items[0].accepted
}

// Push 接管序列化后的只读载荷。容量不足时拒绝，不占用序号。
func (b *SendBuffer) Push(payload []byte) bool {
	if len(b.items) >= b.maxSize || len(payload) > b.maxBytes-b.bytes {
		return false
	}
	b.items = append(b.items, item{payload, time.Now()})
	b.bytes += len(payload)
	return true
}

// Attempt 在开始 I/O 之前调用。对端可能在本端 Write 返回前就确认该包。
func (b *SendBuffer) Attempt(position uint64) (payload []byte, replay bool, ok bool) {
	if position <= b.acked || position > b.Accepted() || position > b.attempted+1 {
		return nil, false, false
	}
	replay = position <= b.attempted
	b.attempted = max(b.attempted, position)
	return b.items[position-b.acked-1].payload, replay, true
}

// position 将线上值映射到 acked 附近的真实逻辑位置。窗口限制在半个周期以内，
// 既能区分旧 ACK 与未来 ACK，又不能把首次发送前的 0 和回绕点混为一谈。
func (b *SendBuffer) position(ack uint32) (uint64, bool) {
	if ack == 0 {
		return 0, true
	}
	delta := (uint64(ack) + period - uint64(Seq(b.acked))) % period
	if delta > period/2 {
		back := period - delta
		if back >= b.acked {
			return 0, false
		}
		return b.acked - back, true
	}
	pos := b.acked + delta
	return pos, pos != 0 && pos <= b.attempted
}

// CanResumeFrom 比普通确认更严格，已释放的历史不可能再补发。
func (b *SendBuffer) CanResumeFrom(ack uint32) bool {
	p, ok := b.position(ack)
	return ok && p >= b.acked
}

func (b *SendBuffer) Ack(ack uint32) (int, error) {
	pos, ok := b.position(ack)
	if !ok {
		return 0, ErrInvalidAck
	}
	if pos <= b.acked {
		return 0, nil
	}
	count := int(pos - b.acked)
	for i := range count {
		b.bytes -= len(b.items[i].payload)
	}
	clear(b.items[:count])
	b.items = b.items[count:]
	b.acked = pos
	return count, nil
}

func (b *SendBuffer) Clear() {
	b.items = nil
	b.bytes = 0
	b.attempted = 0
	b.acked = 0
}
