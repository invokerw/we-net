package reliable

import (
	"errors"
	"time"
)

var ErrInvalidAck = errors.New("reliable: acknowledgment outside attempted history")

type item struct {
	payload    []byte
	acceptedAt time.Time // 首次入队时间，重发时保持不变
}

// SendBuffer 用固定容量的环形缓冲区保存未确认的消息，包括离线期间入队的消息。
// 逻辑位置从 1 开始，始终满足 acked <= attempted <= Accepted()。
// 这些进度跨连接保留，每条连接独立维护下一次写入的位置。
// 调用方使用同一把会话锁保护所有读写。
type SendBuffer struct {
	items     []item // 环形数组，长度即消息条数上限
	size      int    // 已占用的槽位数，包括尚未尝试发送的消息
	acked     uint64 // 对端已累计确认到的逻辑位置
	attempted uint64 // 已尝试发送的最高逻辑位置，也是对端可确认的上限
	bytes     int    // 未确认载荷的总字节数，仅用于统计
}

// NewSendBuffer 创建最多保留 maxMessages 条未确认消息的发送缓冲区。
// 调用方需将条数限制在序列号周期的一半以内，以便回绕时区分新旧 ACK。
func NewSendBuffer(maxMessages int) *SendBuffer {
	return &SendBuffer{items: make([]item, max(0, maxMessages))}
}

// slot 将从 1 开始的逻辑位置映射到环形数组，线上序列号回绕不影响槽位顺序。
func (b *SendBuffer) slot(position uint64) *item {
	return &b.items[(position-1)%uint64(len(b.items))]
}

// Size 返回当前未确认的消息条数。
func (b *SendBuffer) Size() int {
	return b.size
}

// Bytes 返回当前未确认消息的载荷总字节数。
func (b *SendBuffer) Bytes() int {
	return b.bytes
}

// Accepted 返回最近一次成功入队的逻辑位置。全部确认后，该位置与 Acked() 相同。
func (b *SendBuffer) Accepted() uint64 {
	return b.acked + uint64(b.size)
}

// Acked 返回对端已累计确认到的逻辑位置，0 表示尚未确认任何消息。
func (b *SendBuffer) Acked() uint64 {
	return b.acked
}

// Oldest 返回最早一条未确认消息的入队时间，缓冲区为空时返回时间零值。
func (b *SendBuffer) Oldest() time.Time {
	if b.size == 0 {
		return time.Time{}
	}
	return b.slot(b.acked + 1).acceptedAt
}

// Push 将载荷追加到缓冲区末尾。入队成功后 Accepted() 加 1，attempted 保持不变。
// 缓冲区直接持有入队的 payload，调用方不得再修改它。
// 缓冲区满时返回 false，不覆盖未确认的消息，也不占用逻辑位置。
func (b *SendBuffer) Push(payload []byte) bool {
	if b.size == len(b.items) {
		return false
	}

	slot := b.slot(b.Accepted() + 1)
	slot.payload = payload
	slot.acceptedAt = time.Now()
	b.size++
	b.bytes += len(payload)
	return true
}

// Attempt 登记一次发送尝试并返回指定逻辑位置的只读载荷。replay 表示此前已尝试发送。
// 位置不在缓冲区内，或首次发送时跳过了前面的消息，均返回 ok=false。
// 写协程须在开始 I/O 前调用，因为对端的 ACK 可能早于本端 Write 返回。
func (b *SendBuffer) Attempt(position uint64) (payload []byte, replay bool, ok bool) {
	if position <= b.acked || position > b.Accepted() || position > b.attempted+1 {
		return nil, false, false
	}

	replay = position <= b.attempted
	b.attempted = max(b.attempted, position)
	return b.slot(position).payload, replay, true
}

// position 将线上的 uint32 ACK 映射到离 acked 最近的逻辑位置。
// 若该位置超出本会话已尝试发送的范围，第二个返回值为 false。
func (b *SendBuffer) position(ack uint32) (uint64, bool) {
	// 0 只表示初始进度。序列号回绕时会跳过 0，直接从 1 开始。
	if ack == 0 {
		return 0, true
	}

	// 沿发送方向前进超过半个周期时，按反方向的较短距离解析为旧 ACK。
	forward := (uint64(ack) + period - uint64(Seq(b.acked))) % period
	if forward > period/2 {
		backward := period - forward
		if backward >= b.acked {
			// 非零 ACK 不能指向初始位置或更早的位置。
			return 0, false
		}
		return b.acked - backward, true
	}

	pos := b.acked + forward
	return pos, pos != 0 && pos <= b.attempted
}

// CanResumeFrom 判断能否从对端报告的 ACK 之后继续发送，不修改缓冲区。
// 恢复位置必须落在 [acked, attempted] 内。落后于 acked 时，所需消息已被释放。
func (b *SendBuffer) CanResumeFrom(ack uint32) bool {
	pos, ok := b.position(ack)
	return ok && pos >= b.acked
}

// Ack 处理对端的累计 ACK，释放已确认的消息并返回本次释放的条数。
// 0、重复确认和有效的旧确认均返回 (0, nil)。无效确认返回 ErrInvalidAck。
func (b *SendBuffer) Ack(ack uint32) (int, error) {
	pos, ok := b.position(ack)
	if !ok {
		return 0, ErrInvalidAck
	}
	if pos <= b.acked {
		return 0, nil
	}

	// 只清空本次确认的槽位，及时释放载荷引用，保留其余消息的原位置。
	count := int(pos - b.acked)
	for i := range count {
		slot := b.slot(b.acked + 1 + uint64(i))
		b.bytes -= len(slot.payload)
		*slot = item{}
	}
	b.size -= count
	b.acked = pos
	return count, nil
}

// Clear 清空发送历史，将入队、发送尝试和确认进度归零，保留容量上限。
func (b *SendBuffer) Clear() {
	clear(b.items)
	b.size = 0
	b.bytes = 0
	b.attempted = 0
	b.acked = 0
}
