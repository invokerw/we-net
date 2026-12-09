package server

import (
	"bytes"
	"container/heap"
	"time"
)

// Each wheel bucket orders exact deadlines within its time interval. A slot
// may contain successive turns of the wheel if the process was suspended.
// All entries have the same grace, so the earliest expiry is also the first
// budget eviction. One process timer can sleep until that exact deadline.
type expiryWheel struct {
	origin      time.Time
	grace, step time.Duration
	buckets     [64]offlineHeap
	count       int
}

func (w *expiryWheel) init(grace time.Duration) {
	w.origin = time.Now()
	w.grace = grace
	w.step = max(time.Millisecond, grace/time.Duration(len(w.buckets)))
}
func (w *expiryWheel) bucket(e *entry) *offlineHeap {
	tick := e.detachedAt.Add(w.grace).Sub(w.origin) / w.step
	return &w.buckets[uint64(tick)%uint64(len(w.buckets))]
}
func (w *expiryWheel) add(e *entry) {
	heap.Push(w.bucket(e), e)
	w.count++
}
func (w *expiryWheel) remove(e *entry) {
	heap.Remove(w.bucket(e), e.index)
	w.count--
}
func (w *expiryWheel) oldest() *entry {
	if w.count == 0 {
		return nil
	}
	var first *entry
	for _, bucket := range w.buckets {
		if len(bucket) > 0 && (first == nil || older(bucket[0], first)) {
			first = bucket[0]
		}
	}
	return first
}
func older(a, b *entry) bool {
	if a.detachedAt.Equal(b.detachedAt) {
		left, right := a.engine.ID(), b.engine.ID()
		return bytes.Compare(left[:], right[:]) < 0
	}
	return a.detachedAt.Before(b.detachedAt)
}

type offlineHeap []*entry

func (h offlineHeap) Len() int           { return len(h) }
func (h offlineHeap) Less(i, j int) bool { return older(h[i], h[j]) }
func (h offlineHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *offlineHeap) Push(x any) {
	r := x.(*entry)
	r.index = len(*h)
	*h = append(*h, r)
}
func (h *offlineHeap) Pop() any {
	a := *h
	i := len(a) - 1
	r := a[i]
	a[i] = nil
	*h = a[:i]
	r.index = -1
	return r
}
