package server

import "sync/atomic"

// Stats 包含当前会话数和服务端自创建以来的累计计数。
type Stats struct {
	Sessions, Connected, Disconnected int
	Accepted                          uint64 // 监听器接收的链路总数，包含 Rejected
	Rejected                          uint64 // 因握手名额已满而关闭的链路数
	HandshakeTimeouts                 uint64 // 包括收到认证或恢复请求前的握手超时
	AuthSuccesses, AuthFailures       uint64
	ResumeSuccesses, ResumeFailures   uint64
	Sent, Received, Kicked, Destroyed uint64
}

type serverStats struct {
	accepted, rejected atomic.Uint64
	handshakeTimeouts  atomic.Uint64
	auth, resume       requestStats
	sent, received     atomic.Uint64
	kicked, destroyed  atomic.Uint64
}

type requestStats struct {
	successes, failures atomic.Uint64
}

func (r *requestStats) record(err error) {
	if err != nil {
		r.failures.Add(1)
	} else {
		r.successes.Add(1)
	}
}

// Stats 按会话索引统计当前状态。超时的认证或恢复请求也计入对应的失败次数。
func (s *Server) Stats() Stats {
	st := s.manager.SessionStats()
	return Stats{
		Sessions:          st.Total,
		Connected:         st.Connected,
		Disconnected:      st.Disconnected,
		Accepted:          s.stats.accepted.Load(),
		Rejected:          s.stats.rejected.Load(),
		HandshakeTimeouts: s.stats.handshakeTimeouts.Load(),
		AuthSuccesses:     s.stats.auth.successes.Load(),
		AuthFailures:      s.stats.auth.failures.Load(),
		ResumeSuccesses:   s.stats.resume.successes.Load(),
		ResumeFailures:    s.stats.resume.failures.Load(),
		Sent:              s.stats.sent.Load(),
		Received:          s.stats.received.Load(),
		Kicked:            s.stats.kicked.Load(),
		Destroyed:         s.stats.destroyed.Load(),
	}
}
