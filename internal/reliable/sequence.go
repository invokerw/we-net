// Package reliable 管理会话的发送序号、接收进度和未确认数据包。
package reliable

import "sync"

// Sequence 序列号管理器
type Sequence struct {
	mu      sync.Mutex
	next    uint32 // 下一个发送序列号
	current uint32 // 最近一次发出的序列号
	issued  bool
}

// NewSequence 创建序列号管理器
func NewSequence() *Sequence {
	return &Sequence{
		next: 1,
	}
}

// Next 获取下一个序列号并递增
func (s *Sequence) Next() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()

	seq := s.next
	s.current = seq
	s.issued = true
	s.next = nextSeq(seq)
	return seq
}

// Current 获取当前序列号 (不递增)
func (s *Sequence) Current() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.issued {
		return 0
	}
	return s.current
}

// Reset 重置序列号 (用于重连后恢复)
func (s *Sequence) Reset(next uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next = normalizeSeq(next)
	s.current = 0
	s.issued = false
}

func normalizeSeq(seq uint32) uint32 {
	if seq == 0 {
		return 1
	}
	return seq
}

func nextSeq(seq uint32) uint32 {
	if seq == ^uint32(0) {
		return 1
	}
	return normalizeSeq(seq + 1)
}

// seqAfter 判断 a 是否在 b 之后 (处理回绕)
func seqAfter(a, b uint32) bool {
	return int32(a-b) > 0
}

// SeqBetween 判断 seq 是否在 (start, end] 区间内
func SeqBetween(seq, start, end uint32) bool {
	return seqAfter(seq, start) && !seqAfter(seq, end)
}

// AckPosition 以已尝试写出的最后一条 APP 为基准还原累计确认位置。
// 0 表示没有确认。序号跳过 0，按半个序号空间区分迟到和越界的 ACK。
func AckPosition(ack uint32, attempted uint64) (uint64, bool) {
	if ack == 0 {
		return 0, true
	}
	const period = uint64(^uint32(0))
	if uint64(ack) > attempted {
		return 0, false
	}
	behind := (attempted - uint64(ack)) % period
	return attempted - behind, behind <= period/2
}
