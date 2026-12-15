package server

import (
	"time"

	"github.com/invokerw/we-net/session"
)

type Stats struct {
	ActiveSessions     uint64 `json:"active_sessions"`
	DetachedSessions   uint64 `json:"detached_sessions"`
	DetachedBytes      uint64 `json:"detached_bytes"`
	HandshakesInFlight uint64 `json:"handshakes_in_flight"`
	SendBufBytes       uint64 `json:"send_buf_bytes"`
	RecvBufBytes       uint64 `json:"recv_buf_bytes"`
	ResumeAttempts     uint64 `json:"resume_attempts"`
	ResumeSuccesses    uint64 `json:"resume_successes"`
	ResumeFailures     uint64 `json:"resume_failures"`
	DetachedEvictions  uint64 `json:"detached_evictions"`
	Retransmits        uint64 `json:"retransmits"`
	Duplicates         uint64 `json:"duplicates"`
}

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

func (r *sessionRegistry) stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	st := r.totals
	st.DetachedBytes = uint64(r.bytes)
	st.DetachedSessions = uint64(r.offline.count)
	for _, shard := range r.shards {
		for _, e := range shard {
			stats := e.engine.Stats()
			if stats.State == session.StateActive || stats.State == session.StateRecovering {
				st.ActiveSessions++
			}
			st.Duplicates += stats.Duplicates
			st.Retransmits += stats.Retransmits
		}
	}
	st.SendBufBytes = r.sendBudget.Used()
	st.RecvBufBytes = r.recvBudget.Used()
	return st
}
