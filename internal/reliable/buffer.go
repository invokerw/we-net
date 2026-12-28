package reliable

import (
	"errors"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/codec"
)

const DefaultBufferSize = 1000

var ErrInvalidAck = errors.New("reliable: acknowledgment outside send history")

// BufferItem 和发送队列共享同一个只读 Packet，重发时只复制包头。
type BufferItem struct {
	Seq        uint32
	Packet     *codec.Packet
	acceptedAt time.Time
}

// SendBuffer 是固定容量的恢复历史。满时只覆盖最旧的引用，已入队的包仍会正常写出。
type SendBuffer struct {
	mu      sync.RWMutex
	items   []BufferItem
	head    int    // 最旧一项的位置
	size    int    // 环中有效项数
	baseSeq uint32 // 最旧一项的前驱，随确认或淘汰推进，不代表对端已经确认
	lastSeq uint32 // 最后入环的序号，即使历史已全部确认仍保留
	bytes   int
}

func NewSendBuffer(maxSize int) *SendBuffer {
	if maxSize <= 0 {
		maxSize = DefaultBufferSize
	}
	return &SendBuffer{items: make([]BufferItem, maxSize)}
}

func (b *SendBuffer) Push(packet *codec.Packet) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if packet == nil || packet.Seq == 0 || b.lastSeq != 0 && packet.Seq != nextSeq(b.lastSeq) {
		return ErrUnexpectedSeq
	}
	if b.lastSeq == 0 {
		b.baseSeq = packet.Seq - 1
	}
	if b.size == len(b.items) {
		b.popFront()
	}
	tail := (b.head + b.size) % len(b.items)
	b.items[tail] = BufferItem{Seq: packet.Seq, Packet: packet, acceptedAt: time.Now()}
	b.size++
	b.lastSeq = packet.Seq
	b.bytes += len(packet.Payload)
	return nil
}

// 调用者持有写锁，且环中至少有一条消息。
func (b *SendBuffer) popFront() {
	item := &b.items[b.head]
	b.baseSeq = item.Seq
	b.bytes -= len(item.Packet.Payload)
	*item = BufferItem{}
	b.head = (b.head + 1) % len(b.items)
	b.size--
}

// Ack 返回本次实际释放的历史条数。已淘汰的包仍可收到迟到的 ACK。
func (b *SendBuffer) Ack(ack uint32) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ack == 0 {
		return 0, nil
	}
	if b.lastSeq == 0 || seqAfter(ack, b.lastSeq) {
		return 0, ErrInvalidAck
	}
	before := b.size
	for b.size > 0 && !seqAfter(b.items[b.head].Seq, ack) {
		b.popFront()
	}
	return before - b.size, nil
}

// GetUnacked 按发送顺序返回指针快照。覆盖环中的槽位不会修改快照里的包。
func (b *SendBuffer) GetUnacked(afterSeq uint32) []*codec.Packet {
	b.mu.RLock()
	defer b.mu.RUnlock()
	packets := make([]*codec.Packet, 0, b.size)
	for i := range b.size {
		item := &b.items[(b.head+i)%len(b.items)]
		if afterSeq == 0 || seqAfter(item.Seq, afterSeq) {
			packets = append(packets, item.Packet)
		}
	}
	return packets
}

func (b *SendBuffer) GetAll() []*codec.Packet { return b.GetUnacked(0) }

func (b *SendBuffer) Size() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.size
}

func (b *SendBuffer) Bytes() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.bytes
}

func (b *SendBuffer) Oldest() time.Time {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.size == 0 {
		return time.Time{}
	}
	return b.items[b.head].acceptedAt
}

func (b *SendBuffer) Clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	clear(b.items)
	b.head, b.size, b.bytes = 0, 0, 0
	b.baseSeq, b.lastSeq = 0, 0
}

func (b *SendBuffer) MinSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.size == 0 {
		return 0
	}
	return b.items[b.head].Seq
}

func (b *SendBuffer) MaxSeq() uint32 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.size == 0 {
		return 0
	}
	return b.lastSeq
}

// CanResumeFrom 要求对端缺少的完整后缀仍在环中。0 仅表示从未接收。
func (b *SendBuffer) CanResumeFrom(ack uint32) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return ack == b.baseSeq || ack != 0 && SeqBetween(ack, b.baseSeq, b.lastSeq)
}
