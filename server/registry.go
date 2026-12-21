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

// entry 在会话存续期间保留同一个引擎，候选连接和离线索引随链路状态更新。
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

// mu 让预留、READY 处理、过期回收和冻结操作串行执行。
// 持有 mu 时可以再获取 Engine.mu。这里的操作都无需获取 Server.mu。
type sessionRegistry struct {
	mu       sync.Mutex
	stopping bool // 停服开始后拒绝新预留及尚未提交的绑定
	handler  EventHandler
	logger   *slog.Logger
	handlers sync.WaitGroup // 等待已交付会话的业务回调和链路清理全部结束
	limits   Limits         // 资源限制
	totals   Stats          // 恢复握手计数，以及已移除会话的补发和重复帧计数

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

// 首次 OPEN 提交后启动业务协程。后续 RESUME 复用同一个协程和会话对象。
func (r *sessionRegistry) startHandler(e *entry) {
	events := e.pending
	if events == nil {
		return
	}
	e.pending = nil
	r.handlers.Go(func() {
		events.Run(e.engine.Session(), r.handler)
		// 在服务端调用 OnShutdown 前，等待旧链路的写协程退出。
		_ = e.engine.End(context.Background(), session.Normal)
	})
}

// retire 从注册表和离线索引移除会话，撤销恢复资格并保留累计统计。
// 调用时须持有 r.mu，已启动的业务协程自行完成清理。
func (r *sessionRegistry) retire(e *entry) {
	id := e.engine.ID()
	delete(r.shard(id), id)
	r.removeOffline(e)
	e.digest = secure.TokenDigest{}
	if e.candidate != nil {
		e.candidate.cancel()
		e.candidate = nil
	}
	if e.pending != nil {
		e.pending.Discard()
		e.pending = nil
	}
	r.changes.Forget(e.engine)
	stats := e.engine.Stats()
	r.totals.Retransmits += stats.Retransmits
	r.totals.Duplicates += stats.Duplicates
}

// freeze 禁止新的握手提交，并在等待握手协程退出前冻结所有会话的发送队列。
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

// drain 在握手协程全部退出后并发排空各会话，所有会话共用同一个停服期限。
// 等待排空时释放注册表锁，让业务回调能在停服期间执行完毕。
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
