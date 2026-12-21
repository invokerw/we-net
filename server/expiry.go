package server

import (
	"bytes"
	"container/heap"
	"time"
)

// expiryWheel 用时间轮管理离线会话的过期时间，只需一个定时器等待最近的截止时间。
// 每个时间槽用最小堆按精确的截止时间排序。进程暂停后，同一槽内可能积累多轮的条目。
type expiryWheel struct {
	origin      time.Time       // 时间轮计算槽位的基准时刻
	grace, step time.Duration   // 离线宽限期、每个时间槽覆盖的时长
	buckets     [64]offlineHeap // 按到期时间分槽，每个堆顶是该槽最早过期的会话
	count       int             // 所有槽内的离线会话总数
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

// oldest 只比较各槽的堆顶即可找到最早过期的会话，无需遍历全部离线会话。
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
