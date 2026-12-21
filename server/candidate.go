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
	entry  *entry
	cancel context.CancelFunc // 会话过期或移除时中断尚未结束的握手
	resume bool               // 区分恢复原会话和首次创建，决定放弃预留时是否保留会话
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
	cur, err := e.engine.Reserve(req)
	if err != nil {
		// 从 reconcile 到 Reserve 之间，旧链路的接收队列可能溢出。
		// 该关闭原因仅适用于旧链路，此时恢复令牌已经失效。
		if err == session.ReceiveQueueFull {
			err = session.SessionGone
		}
		return nil, wire.Control{}, err
	}
	e.epoch++
	cand := &candidate{entry: e, cancel: cancel, resume: true}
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
func (r *sessionRegistry) abandon(c *candidate, cause error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := c.entry; e.candidate == c {
		e.candidate = nil
		if c.resume {
			e.engine.Abandon(cause)
		} else {
			// 只有已提交 OPEN 的会话才能在断线后保留。
			// 释放注册表锁之前，先注销临时 SID 和令牌。
			e.engine.Stop(session.SessionGone)
		}
		r.reconcile(time.Now())
	}
}

// commit 收到 READY 后重新检查会话和预留，再提交绑定并移除离线记录。
// 网络交互期间不持有 r.mu，会话可能已在等待 READY 时过期。
func (r *sessionRegistry) commit(ctx context.Context, c *candidate, link *protocol.Binding, ready wire.Control, finishHandshake func()) error {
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
	first := e.engine.Ready(wire.ReadyOK, e.epoch)
	deadline, _ := ctx.Deadline()
	if err := e.engine.Commit(link, ready, first, deadline); err != nil {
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
