// Package reliable 管理每个方向的连续进度。调用方用同一把会话锁保护发送、确认和接收提交。
package reliable

import "math"

// 逻辑位置从 1 开始。线上跳过零，故一个周期只有 MaxUint32 项。
const period = uint64(math.MaxUint32)

func Seq(position uint64) uint32 {
	if position == 0 {
		return 0
	}
	return uint32((position-1)%period + 1)
}

// RecvTracker 的零值表示尚未接收。成功交给有序队列后才调用 Receive。
type RecvTracker struct{ through uint64 }

func (r *RecvTracker) LastSeq() uint32          { return Seq(r.through) }
func (r *RecvTracker) Position() uint64         { return r.through }
func (r *RecvTracker) Expected(seq uint32) bool { return seq == Seq(r.through+1) }
func (r *RecvTracker) Receive(seq uint32) bool {
	if !r.Expected(seq) {
		return false
	}
	r.through++
	return true
}
