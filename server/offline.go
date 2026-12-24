package server

import (
	"context"
	"time"

	"github.com/invokerw/we-net/session"
)

func (r *sessionRegistry) removeOffline(e *entry) {
	if e.index >= 0 {
		r.offline.remove(e)
	}
}

// reconcile 在持有 r.mu 时根据引擎状态更新离线索引，并回收截至 now 已过期的会话。
// 收到 READY 后，写 READY_OK 前会先检查会话是否过期。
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
		case e.index < 0:
			e.detachedAt = v.Offline
			r.offline.add(e)
		}
	}
	for oldest := r.offline.oldest(); oldest != nil; oldest = r.offline.oldest() {
		if now.Before(oldest.detachedAt.Add(r.limits.GracePeriod)) {
			break
		}
		if c := oldest.candidate; c != nil && c.prepared != nil {
			// 应答可能已经送达。等本次写入结束再决定提交或回收，其他会话照常过期。
			r.removeOffline(oldest)
			c.expired = true
			continue
		}
		oldest.engine.Stop(session.SessionGone)
		r.retire(oldest)
	}
}

// reap 只为最早过期的离线会话设置定时器。状态变化时提前唤醒，重新计算截止时间。
func (r *sessionRegistry) reap(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		r.mu.Lock()
		r.reconcile(time.Now())
		var due <-chan time.Time
		if oldest := r.offline.oldest(); oldest != nil {
			timer.Reset(time.Until(oldest.detachedAt.Add(r.limits.GracePeriod)))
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
