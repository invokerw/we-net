package server

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
)

type entry struct {
	engine  *protocol.Engine
	pending *protocol.Dispatcher // 等待首次握手成功后启动的事件分派器
	digest  secure.TokenDigest   // 恢复令牌摘要，用于验证重连请求
	offer   protocol.Offer       // 握手时固定的链路与通信参数

	candidate  *candidate // 当前正在握手、尚未提交的候选连接预留
	epoch      uint64     // 连接代次，首次为 1，每次成功预留重连时递增
	detachedAt time.Time  // 离线时间
	index      int        // 在离线最小堆中的位置，`-1` 表示不在堆中
}

// mu serializes reservation, READY, expiry and freeze. It can nest
// Engine.mu. No operation here needs to take Server.mu.
type sessionRegistry struct {
	mu       sync.Mutex
	stopping bool
	handler  EventHandler
	logger   *slog.Logger
	handlers sync.WaitGroup
	limits   Limits // 资源限制
	totals   Stats

	shards  [32]map[session.ID]*entry // 会话索引
	offline expiryWheel               // 管理离线会话的过期时间
	changes *protocol.Changes         // 收集 Engine 的状态变化
}

func (r *sessionRegistry) init(limits Limits, handler EventHandler) {
	r.limits, r.handler = limits, handler
	r.offline.init(limits.GracePeriod)
	for i := range r.shards {
		r.shards[i] = make(map[session.ID]*entry)
	}
	r.changes = protocol.NewChanges()
}

func (r *sessionRegistry) shard(id session.ID) map[session.ID]*entry {
	return r.shards[int(id[0])%len(r.shards)]
}

func (r *sessionRegistry) register(e *entry) {
	e.index = -1
	id := e.engine.ID()
	r.shard(id)[id] = e
	e.pending = e.engine.Subscribe(r.changes)
}

// A failed first handshake can leave a resumable entry. Start its handler
// exactly once, when either OPEN or a subsequent RESUME commits.
// 一个逻辑 Session 对应一个长期存活的业务消息消费协程。
// 即使底层 TCP 连接更换多次，这个协程和业务 Session 对象依然可以复用
func (r *sessionRegistry) startHandler(e *entry) {
	events := e.pending
	if events == nil {
		return
	}
	e.pending = nil
	r.handlers.Go(func() {
		events.Run(e.engine.Session(), r.handler)
		// Join retiring writers before the server publishes OnShutdown.
		_ = e.engine.End(context.Background(), session.Normal)
	})
}

func (r *sessionRegistry) retire(e *entry) {
	id := e.engine.ID()
	delete(r.shard(id), id)
	r.removeOffline(e)
	e.digest = secure.TokenDigest{}
	if e.candidate != nil {
		e.candidate.cancel()
		e.candidate = nil
	}
	r.changes.Forget(e.engine)
	stats := e.engine.Stats()
	r.totals.Retransmits += stats.Retransmits
	r.totals.Duplicates += stats.Duplicates
}

func (r *sessionRegistry) freeze() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopping = true
	for _, shard := range r.shards {
		for _, e := range shard {
			e.engine.Freeze()
		}
	}
}

// Called after all handshake workers have exited. Wait outside the lock so
// application callbacks can finish during shutdown.
func (r *sessionRegistry) drain(ctx context.Context) {
	var draining sync.WaitGroup
	r.mu.Lock()
	for _, shard := range r.shards {
		for _, e := range shard {
			last := e.engine.Freeze()
			draining.Go(func() { e.engine.Drain(ctx, last) })
		}
	}
	r.mu.Unlock()
	draining.Wait()
	r.mu.Lock()
	r.reconcile(time.Now())
	r.mu.Unlock()
}
