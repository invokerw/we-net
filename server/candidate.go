package server

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// candidate 从收到 OPEN 或 RESUME 起持有预留，直到提交、放弃或过期。
// 只有会话注册表可以访问其 entry。
type candidate struct {
	entry    *entry
	cancel   context.CancelFunc        // 会话过期或移除时中断尚未结束的握手
	resume   bool                      // 区分恢复原会话和首次创建，决定放弃预留时是否保留会话
	peer     protocol.Cursors          // 对端在 RESUME 中承诺的游标
	prepared *protocol.PreparedBinding // 校验 READY 后保留本轮补发数据，直到 READY_OK 写完
	expired  bool                      // 写 READY_OK 时原离线宽限期已过，写失败时立即回收
}

// reserve 为 OPEN 创建临时会话，或在核对令牌、通信参数和游标后为 RESUME 预留新绑定。
// 同一个会话只允许一个候选连接等待 READY。
func (r *sessionRegistry) reserve(ctx context.Context, cancel context.CancelFunc, offer protocol.Offer, req wire.Control) (*candidate, wire.Control, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	if r.stopping {
		return nil, wire.Control{}, session.Shutdown
	}
	if err := ctx.Err(); err != nil {
		return nil, wire.Control{}, err
	}
	if req.Kind == wire.Open {
		return r.open(cancel, offer)
	}
	e := r.shard(req.SID)[req.SID]
	// Reserve 会隔离当前链路，禁用恢复时要先拒绝接管请求。
	if e == nil || r.limits.GracePeriod == 0 {
		return nil, wire.Control{}, session.SessionGone
	}
	if !e.digest.Matches(req.Token) {
		return nil, wire.Control{}, session.AuthDenied
	}
	if err := e.offer.CheckResume(offer); err != nil {
		return nil, wire.Control{}, err
	}
	if e.candidate != nil {
		return nil, wire.Control{}, session.Busy
	}
	peer := protocol.Cursors{Rx: req.Ack, TxAck: req.TxAck, TxTried: req.TxTried}
	cur, err := e.engine.Reserve(peer)
	if err != nil {
		// 从 reconcile 到 Reserve 之间，旧链路的接收队列可能溢出。
		// 该关闭原因仅适用于旧链路，此时恢复令牌已经失效。
		if err == session.ReceiveQueueFull {
			err = session.SessionGone
		}
		return nil, wire.Control{}, err
	}
	e.epoch++
	cand := &candidate{entry: e, cancel: cancel, resume: true, peer: peer}
	e.candidate = cand
	r.reconcile(time.Now()) // 接管活动链路时开始计算新的宽限期
	if e.candidate != cand {
		return nil, wire.Control{}, session.SessionGone
	}
	return cand, wire.Control{Kind: wire.ResumeOK, Epoch: e.epoch, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}, nil
}

// open 在注册表锁内分配会话 ID 和恢复令牌。令牌通过 OPEN_OK 交给客户端，表中只留摘要。
func (r *sessionRegistry) open(cancel context.CancelFunc, offer protocol.Offer) (*candidate, wire.Control, error) {
	codec, err := offer.DataCodec()
	if err != nil {
		return nil, wire.Control{}, err
	}
	var id session.ID
	for {
		rand.Read(id[:])
		if r.shard(id)[id] == nil {
			break
		}
	}
	token, digest := secure.NewToken()
	ok := wire.Control{Kind: wire.OpenOK, SID: id, Token: token, Epoch: 1}
	eng, err := protocol.NewEngine(id, r.limits.Limits, codec)
	if err != nil {
		return nil, wire.Control{}, err
	}
	eng.SetLogger(r.logger)
	e := &entry{engine: eng, digest: digest, epoch: 1, offer: offer}
	e.candidate = &candidate{entry: e, cancel: cancel}
	r.register(e)
	return e.candidate, ok, nil
}

// abandon 只撤销仍属于该候选连接的预留，避免迟到的失败影响后续重连。
func (r *sessionRegistry) abandon(c *candidate) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := c.entry; e.candidate == c {
		e.candidate = nil
		if !c.resume || c.expired {
			// 首次握手失败或原宽限期已过，立即注销 SID 和令牌。
			e.engine.Stop(session.SessionGone)
		}
		r.reconcile(time.Now())
	}
}

// prepare 在写 READY_OK 前复核到期时间、候选归属和发送历史。
// 写应答期间仍由该候选独占会话，握手超时限制网络写入时间。
func (r *sessionRegistry) prepare(ctx context.Context, c *candidate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	e := c.entry
	if r.stopping {
		return session.Shutdown
	}
	if e.candidate != c {
		return session.SessionGone
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	prepared, err := e.engine.Prepare(e.epoch, c.peer)
	if err != nil {
		return err
	}
	c.prepared = prepared
	return nil
}

// commit 在 READY_OK 写成功后接管链路，停服和业务关闭仍可终止会话。
func (r *sessionRegistry) commit(c *candidate, link *protocol.Binding, finishHandshake func()) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := c.entry
	if r.stopping {
		return session.Shutdown
	}
	if e.candidate != c {
		return session.SessionGone
	}
	if err := e.engine.Commit(link, c.prepared); err != nil {
		return err
	}
	e.candidate = nil
	r.removeOffline(e)
	if c.resume {
		r.totals.ResumeSuccesses++
	}
	// 先释放握手名额，再将已提交的会话交给业务层。
	finishHandshake()
	r.startHandler(e)
	return nil
}
