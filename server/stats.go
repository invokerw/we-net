package server

import (
	"time"

	"github.com/invokerw/we-net/session"
)

// Stats 汇总所有监听端点的统计。会话数、握手数和缓冲区占用反映当前状态，
// 恢复、补发和重复帧计数从服务启动起累计。
type Stats struct {
	ActiveSessions     uint64 `json:"active_sessions"`      // 已绑定链路的会话数，含正在补发的会话
	DetachedSessions   uint64 `json:"detached_sessions"`    // 仍在宽限期内的离线会话数，含等待恢复提交的会话
	HandshakesInFlight uint64 `json:"handshakes_in_flight"` // 已占用的握手名额，含新建和恢复会话
	SendBufBytes       uint64 `json:"send_buf_bytes"`       // 在册会话历史和待写 DATA 的原始载荷总字节数，同一条只计一次
	RecvBufBytes       uint64 `json:"recv_buf_bytes"`       // 所有在册会话的接收缓冲区总字节数
	ResumeAttempts     uint64 `json:"resume_attempts"`      // 收到并解析出 RESUME 请求的次数
	ResumeSuccesses    uint64 `json:"resume_successes"`     // 服务端已提交恢复绑定的次数，尚不保证客户端收到 READY_OK
	ResumeFailures     uint64 `json:"resume_failures"`      // 收到 RESUME 后未成功提交绑定的次数
	Retransmits        uint64 `json:"retransmits"`          // 累计成功补发的下行 DATA 帧数
	Duplicates         uint64 `json:"duplicates"`           // 累计丢弃的重复上行 DATA 帧数
}

// Stats 汇总会话统计后再读取握手占用，两组数据的采样时刻可能略有不同。
func (s *Server) Stats() Stats {
	st := s.sessions.stats()
	s.admission.mu.Lock()
	st.HandshakesInFlight = uint64(s.admission.handshakes)
	s.admission.mu.Unlock()
	return st
}

func (r *sessionRegistry) resumeAttempted() {
	r.mu.Lock()
	r.totals.ResumeAttempts++
	r.mu.Unlock()
}

func (r *sessionRegistry) resumeFailed() {
	r.mu.Lock()
	r.totals.ResumeFailures++
	r.mu.Unlock()
}

// stats 先回收过期会话，再将已移除会话的累计计数与在册会话的实时数据合并。
func (r *sessionRegistry) stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	st := r.totals
	st.DetachedSessions = uint64(r.offline.count)
	for _, shard := range r.shards {
		for _, e := range shard {
			stats := e.engine.Stats()
			if stats.State == session.StateActive || stats.State == session.StateRecovering {
				st.ActiveSessions++
			}
			st.SendBufBytes += stats.SendBufBytes
			st.RecvBufBytes += stats.RecvBufBytes
			st.Duplicates += stats.Duplicates
			st.Retransmits += stats.Retransmits
		}
	}
	return st
}
