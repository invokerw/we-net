package reliable

import (
	"errors"
	"sync"
)

var (
	ErrDuplicate     = errors.New("reliable: duplicate sequence")
	ErrUnexpectedSeq = errors.New("reliable: unexpected sequence")
)

// RecvTracker 跟踪有序链路上最后一个连续接收的 APP 序号。
type RecvTracker struct {
	mu      sync.Mutex
	lastSeq uint32
}

func NewRecvTracker() *RecvTracker { return &RecvTracker{} }

func (r *RecvTracker) Receive(seq uint32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if seq != nextSeq(r.lastSeq) {
		if seq != 0 && seq == r.lastSeq {
			return ErrDuplicate
		}
		return ErrUnexpectedSeq
	}
	r.lastSeq = seq
	return nil
}

func (r *RecvTracker) LastSeq() uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastSeq
}

func (r *RecvTracker) Reset(lastSeq uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastSeq = lastSeq
}
