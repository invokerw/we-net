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
// 收到 READY 后，提交绑定前会先检查会话是否过期。
// 即使回收协程延迟运行，等待提交的候选连接也无法延长原有宽限期。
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
