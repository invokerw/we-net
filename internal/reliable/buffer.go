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

// SendBuffer 发送缓冲区，存储未确认的消息
type SendBuffer struct {
	mu      sync.RWMutex
	items   []BufferItem
	maxSize int
	minSeq  uint32 // 缓冲区中最早的未确认序列号
	lastSeq uint32 // 最近一次发送的序列号
	ackSeq  uint32 // 最近一次确认通过的累计 ACK
}

// NewSendBuffer 创建发送缓冲区
func NewSendBuffer(maxSize int) *SendBuffer {
	if maxSize <= 0 {
		maxSize = DefaultBufferSize
	}
	return &SendBuffer{
		items:   make([]BufferItem, 0, maxSize),
		maxSize: maxSize,
	}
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
	if len(b.items) >= b.maxSize {
		return ErrBufferFull
	}
	if b.lastSeq != 0 {
		expected := nextSeq(b.lastSeq)
		if packet.Seq != expected {
			return fmt.Errorf("non-contiguous packet seq: expected %d, got %d", expected, packet.Seq)
		}
	}

	b.items = append(b.items, BufferItem{
		Seq:    packet.Seq,
		Packet: packet,
	})
	b.lastSeq = packet.Seq

	if len(b.items) == 1 {
		b.minSeq = packet.Seq
	}

	return nil
}

// Ack 确认序列号，移除所有 seq <= ack 的包。
// 返回 error 表示 ACK 超出了当前已发送窗口。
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

	removed := 0
	for removed < len(b.items) && !seqAfter(b.items[removed].Seq, ack) {
		removed++
	}
	n := copy(b.items, b.items[removed:])
	clear(b.items[n:])
	b.items = b.items[:n]
	b.ackSeq = ack

	if len(b.items) > 0 {
		b.minSeq = b.items[0].Seq
	} else {
		b.minSeq = 0
	}

	return removed, nil
}

// GetUnacked 获取所有未确认的包 (seq > ack)
func (b *SendBuffer) GetUnacked(afterSeq uint32) []*codec.Packet {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var packets []*codec.Packet
	for _, item := range b.items {
		if afterSeq == 0 || seqAfter(item.Seq, afterSeq) {
			packets = append(packets, item.Packet)
		}
	}
	return packets
}

// GetAll 获取所有缓存的包
func (b *SendBuffer) GetAll() []*codec.Packet {
	b.mu.RLock()
	defer b.mu.RUnlock()

	packets := make([]*codec.Packet, len(b.items))
	for i, item := range b.items {
		packets[i] = item.Packet
	}
	return packets
}

// Size 获取缓冲区大小
func (b *SendBuffer) Size() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.items)
}

// Clear 清空缓冲区
func (b *SendBuffer) Clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	clear(b.items)
	b.items = b.items[:0]
	b.minSeq = 0
	b.lastSeq = 0
	b.ackSeq = 0
}

// MinSeq 获取最小序列号
func (b *SendBuffer) MinSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.minSeq
}

// MaxSeq 获取当前缓冲区中最新的未确认序列号（0 表示空）
func (b *SendBuffer) MaxSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.items) == 0 {
		return 0
	}
	return b.items[len(b.items)-1].Seq
}

// CanResumeFrom 判断 peerReceived 是否仍落在当前缓冲窗口内。
// 当缓冲区为空时，peerReceived 也必须追平最后一次已确认的序列号。
func (b *SendBuffer) CanResumeFrom(peerReceived uint32) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if len(b.items) == 0 {
		return peerReceived == b.ackSeq
	}
	if peerReceived == 0 {
		return b.ackSeq == 0 && b.minSeq == 1
	}
	return peerReceived == b.ackSeq || peerReceived == b.minSeq || SeqBetween(peerReceived, b.minSeq, b.lastSeq)
}
