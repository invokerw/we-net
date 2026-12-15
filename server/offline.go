package server

import (
	"context"
	"time"
	"unsafe"

	"github.com/invokerw/we-net/session"
)

func (r *sessionRegistry) removeOffline(e *entry) {
	if e.index >= 0 {
		r.offline.remove(e)
		r.bytes -= e.held
		e.held = 0
	}
}

// Called with r.mu. Detaches and offline queue changes signal a refresh
// while still holding the engine lock. READY always reconciles before commit.
func (r *sessionRegistry) reconcile(now time.Time) {
	for engine := range r.changes.Take() {
		id := engine.ID()
		e := r.shard(id)[id]
		if e == nil || e.engine != engine {
			continue
		}
		v := e.engine.Status()
		switch {
		case v.State == session.StateClosed:
			r.retire(e)
		case v.Offline.IsZero():
			r.removeOffline(e)
		default:
			held := v.Held + int64(unsafe.Sizeof(*e)) + int64(len(e.principal.TenantID)) + int64(len(e.principal.PlayerID))
			if e.pending == nil { // the first commit also allocated the application handle
				held += int64(unsafe.Sizeof(serverSession{}))
			}
			r.bytes += held - e.held
			e.held = held
			if e.index < 0 {
				e.detachedAt = v.Offline
				r.offline.add(e)
			}
		}
	}
	for oldest := r.offline.oldest(); oldest != nil; oldest = r.offline.oldest() {
		expired := !now.Before(oldest.detachedAt.Add(r.grace))
		if !expired && r.offline.count <= r.limits.DetachedSessions && r.bytes <= r.limits.DetachedBytes {
			break
		}
		if !expired {
			r.totals.DetachedEvictions++
		}
		oldest.engine.Stop(session.SessionGone)
		r.retire(oldest)
	}
}

// Offline sends reconcile before returning, including sends during RESUME.
func (r *sessionRegistry) checkOffline() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
}

func (r *sessionRegistry) reap(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		r.mu.Lock()
		r.reconcile(time.Now())
		var due <-chan time.Time
		if oldest := r.offline.oldest(); oldest != nil {
			timer.Reset(time.Until(oldest.detachedAt.Add(r.grace)))
			due = timer.C
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-r.changes.Wake():
		case <-due:
		}
	}
}
