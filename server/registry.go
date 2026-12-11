package server

import (
	"context"
	"sync"
	"time"
	"unsafe"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
)

type entry struct {
	engine    *protocol.Engine
	principal Principal
	digest    secure.TokenDigest

	candidate  *candidate
	epoch      uint64
	detachedAt time.Time
	held       int64
	index      int // -1 while absent from the offline heap
}

type sessionRegistry struct {
	shards  [32]map[session.ID]*entry
	offline expiryWheel
	bytes   int64
	dirtyMu sync.Mutex // never acquire Server.mu while holding dirtyMu
	dirty   map[*entry]struct{}
	wake    chan struct{}
}

func (r *sessionRegistry) init(grace time.Duration) {
	r.offline.init(grace)
	for i := range r.shards {
		r.shards[i] = make(map[session.ID]*entry)
	}
	r.wake = make(chan struct{}, 1)
}
func (r *sessionRegistry) shard(id session.ID) map[session.ID]*entry {
	return r.shards[int(id[0])%len(r.shards)]
}
func (r *sessionRegistry) mark(e *entry) {
	r.dirtyMu.Lock()
	if r.dirty == nil {
		r.dirty = make(map[*entry]struct{})
	}
	r.dirty[e] = struct{}{}
	r.dirtyMu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (s *Server) register(e *entry) {
	e.index = -1
	id := e.engine.ID()
	s.sessions.shard(id)[id] = e
	s.callbacks.Add(1)
	started := false // accessed only by the serial notification dispatcher
	e.engine.Observe(func(tr protocol.Transition) {
		s.handler.OnStateChange(e.engine.Session(), tr.From, tr.To, tr.Cause)
		if tr.To == session.StateActive && !started {
			started = true
			s.callbacks.Go(func() {
				var cb session.Callbacks
				if s.newCallbacks != nil {
					cb = s.newCallbacks(e.principal)
				}
				e.engine.RunCallbacks(cb)
			})
		}
		if tr.To == session.StateClosed {
			// A removed entry can still have a retiring writer holding quota. Join
			// it before OnShutdown, including entries removed ahead of the drain.
			_ = e.engine.End(context.Background(), session.Normal)
			s.callbacks.Done()
		}
	}, func() { s.sessions.mark(e) }, s.checkOffline)
}

func (s *Server) removeOffline(e *entry) {
	if e.index >= 0 {
		s.sessions.offline.remove(e)
		s.sessions.bytes -= e.held
		e.held = 0
	}
}
func (s *Server) retire(e *entry) {
	id := e.engine.ID()
	delete(s.sessions.shard(id), id)
	s.removeOffline(e)
	e.digest = secure.TokenDigest{}
	if e.candidate != nil {
		e.candidate.cancel()
		e.candidate = nil
	}
	s.sessions.dirtyMu.Lock()
	delete(s.sessions.dirty, e)
	s.sessions.dirtyMu.Unlock()
	stats := e.engine.Stats()
	s.totals.Retransmits += stats.Retransmits
	s.totals.Duplicates += stats.Duplicates
}

// Called with Server.mu. Detaches and offline queue changes signal a refresh
// while still holding the engine lock. READY always reconciles before commit.
func (s *Server) reconcile(now time.Time) {
	r := &s.sessions
	r.dirtyMu.Lock()
	dirty := r.dirty
	r.dirty = nil
	r.dirtyMu.Unlock()
	for e := range dirty {
		id := e.engine.ID()
		if r.shard(id)[id] != e {
			continue
		}
		v := e.engine.Status()
		switch {
		case v.State == session.StateClosed:
			s.retire(e)
		case v.Offline.IsZero():
			s.removeOffline(e)
		default:
			held := v.Held + int64(unsafe.Sizeof(*e)) + int64(len(e.principal.TenantID)) + int64(len(e.principal.PlayerID))
			r.bytes += held - e.held
			e.held = held
			if e.index < 0 {
				e.detachedAt = v.Offline
				r.offline.add(e)
			}
		}
	}
	for oldest := r.offline.oldest(); oldest != nil; oldest = r.offline.oldest() {
		expired := !now.Before(oldest.detachedAt.Add(s.grace))
		if !expired && r.offline.count <= s.limits.DetachedSessions && r.bytes <= s.limits.DetachedBytes {
			break
		}
		if !expired {
			s.totals.DetachedEvictions++
		}
		oldest.engine.Stop(session.SessionGone)
		s.retire(oldest)
	}
}

// Offline sends reconcile before returning, including sends during RESUME.
func (s *Server) checkOffline() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconcile(time.Now())
}

func (s *Server) reap() {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		s.mu.Lock()
		s.reconcile(time.Now())
		var due <-chan time.Time
		if oldest := s.sessions.offline.oldest(); oldest != nil {
			timer.Reset(time.Until(oldest.detachedAt.Add(s.grace)))
			due = timer.C
		}
		s.mu.Unlock()
		select {
		case <-s.acceptCtx.Done():
			return
		case <-s.sessions.wake:
		case <-due:
		}
	}
}

func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconcile(time.Now())
	st := s.totals
	st.DetachedBytes = uint64(s.sessions.bytes)
	st.DetachedSessions = uint64(s.sessions.offline.count)
	for _, shard := range s.sessions.shards {
		for _, e := range shard {
			if e.engine.State() == session.StateActive {
				st.ActiveSessions++
			}
			stats := e.engine.Stats()
			st.Duplicates += stats.Duplicates
			st.Retransmits += stats.Retransmits
		}
	}
	st.SendBufBytes = s.sendBudget.Used()
	st.RecvBufBytes = s.recvBudget.Used()
	s.admission.mu.Lock()
	st.HandshakesInFlight = uint64(s.admission.handshakes)
	s.admission.mu.Unlock()
	return st
}
