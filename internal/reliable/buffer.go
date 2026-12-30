package reliable

import (
	"errors"
	"fmt"
	"sync"

	"github.com/invokerw/we-net/internal/codec"
)

const DefaultBufferSize = 1000

var (
	ErrBufferFull = errors.New("send buffer full")
	ErrInvalidAck = errors.New("acknowledgment outside send window")
)

// BufferItem 缓冲区项
type BufferItem struct {
	Seq    uint32
	Packet *codec.Packet
}

// SendBuffer 按发送顺序保存未确认消息。满时拒绝新包，只有累计 ACK 才能释放槽位。
type SendBuffer struct {
	mu      sync.RWMutex
	items   []BufferItem
	head    int    // 最早的未确认项所在的槽位
	size    int    // 有效项数，区分空窗口和满窗口
	lastSeq uint32 // 最近一次发送的序列号
	ackSeq  uint32 // 最近一次确认通过的累计 ACK
}

// NewSendBuffer 创建发送缓冲区
func NewSendBuffer(maxSize int) *SendBuffer {
	if maxSize <= 0 {
		maxSize = DefaultBufferSize
	}
	return &SendBuffer{items: make([]BufferItem, maxSize)}
}

// index 将相对队首的偏移换算为槽位。持锁调用，偏移最多跨过一次数组末尾。
func (b *SendBuffer) index(offset int) int {
	i := b.head + offset
	if i >= len(b.items) {
		i -= len(b.items)
	}
	return i
}

// Push 添加包到缓冲区
func (b *SendBuffer) Push(packet *codec.Packet) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if packet == nil {
		return errors.New("packet is nil")
	}
	if packet.Seq == 0 {
		return errors.New("invalid packet seq 0")
	}
	if b.size == len(b.items) {
		return ErrBufferFull
	}
	if b.lastSeq != 0 {
		expected := nextSeq(b.lastSeq)
		if packet.Seq != expected {
			return fmt.Errorf("non-contiguous packet seq: expected %d, got %d", expected, packet.Seq)
		}
	}

	b.items[b.index(b.size)] = BufferItem{Seq: packet.Seq, Packet: packet}
	b.size++
	b.lastSeq = packet.Seq
	return nil
}

// Ack 释放累计确认的前缀，返回移除的条数。超前确认不改变窗口。
func (b *SendBuffer) Ack(ack uint32) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if ack == 0 {
		return 0, nil
	}
	if b.lastSeq == 0 {
		return 0, fmt.Errorf("%w: no packets sent, got %d", ErrInvalidAck, ack)
	}
	if seqAfter(ack, b.lastSeq) {
		return 0, fmt.Errorf("%w: %d beyond last sent %d", ErrInvalidAck, ack, b.lastSeq)
	}
	if b.ackSeq != 0 && (ack == b.ackSeq || seqAfter(b.ackSeq, ack)) {
		return 0, nil
	}

	b.ackSeq = ack
	// Push 保证序号连续。按 uint32 回绕求出 ACK 后剩余的条数，跨过 0 时扣掉保留序号。
	pending := b.lastSeq - ack
	if ack > b.lastSeq {
		pending--
	}
	if uint64(pending) >= uint64(b.size) {
		return 0, nil
	}
	removed := b.size - int(pending)
	b.discard(removed)
	return removed, nil
}

// discard 在持锁期间清空队首 n 个槽位，跨过数组末尾时分两段清理。
func (b *SendBuffer) discard(n int) {
	if n == 1 {
		b.items[b.head] = BufferItem{}
	} else {
		first := min(n, len(b.items)-b.head)
		clear(b.items[b.head : b.head+first])
		clear(b.items[:n-first])
	}
	b.head = b.index(n)
	b.size -= n
}

// GetUnacked 获取所有未确认的包 (seq > ack)
func (b *SendBuffer) GetUnacked(afterSeq uint32) []*codec.Packet {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var packets []*codec.Packet
	for i := range b.size {
		item := b.items[b.index(i)]
		if afterSeq == 0 || seqAfter(item.Seq, afterSeq) {
			if packets == nil {
				packets = make([]*codec.Packet, 0, b.size-i)
			}
			packets = append(packets, item.Packet)
		}
	}
	return packets
}

// GetAll 获取所有缓存的包
func (b *SendBuffer) GetAll() []*codec.Packet {
	b.mu.RLock()
	defer b.mu.RUnlock()

	packets := make([]*codec.Packet, b.size)
	for i := range packets {
		packets[i] = b.items[b.index(i)].Packet
	}
	return packets
}

// Size 获取缓冲区大小
func (b *SendBuffer) Size() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.size
}

// Clear 清空缓冲区
func (b *SendBuffer) Clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.discard(b.size)
	b.head = 0
	b.lastSeq = 0
	b.ackSeq = 0
}

// MinSeq 获取最小序列号
func (b *SendBuffer) MinSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.size == 0 {
		return 0
	}
	return b.items[b.head].Seq
}

// MaxSeq 获取当前缓冲区中最新的未确认序列号（0 表示空）
func (b *SendBuffer) MaxSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.size == 0 {
		return 0
	}
	return b.lastSeq
}

// CanResumeFrom 判断 peerReceived 是否仍落在当前缓冲窗口内。
// 当缓冲区为空时，peerReceived 也必须追平最后一次已确认的序列号。
func (b *SendBuffer) CanResumeFrom(peerReceived uint32) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.size == 0 {
		return peerReceived == b.ackSeq
	}
	minSeq := b.items[b.head].Seq
	if peerReceived == 0 {
		return b.ackSeq == 0 && minSeq == 1
	}
	return peerReceived == b.ackSeq || peerReceived == minSeq || SeqBetween(peerReceived, minSeq, b.lastSeq)
}
