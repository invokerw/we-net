package server

import (
	"context"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// resume 独占一次恢复预留。写完 READY_OK 之前失败时，保留已入队的补发和原离线期限。
func (s *Server) resume(ctx context.Context, cancel context.CancelFunc, b *protocol.Binding, req wire.Control, finishHandshake func()) (committed bool) {
	attempt, reply, err := s.sessions.reserveResume(ctx, cancel, b.Offer, req)
	defer func() {
		if !committed {
			s.sessions.abortResume(attempt)
		}
	}()
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	if err := b.WriteControl(ctx, reply); err != nil {
		return false
	}
	if err := attempt.prepared.Replay(ctx, b); err != nil {
		// 客户端发现上行历史不足时已发送 REJECT，直接结束握手。
		if err != session.CursorMismatch {
			s.rejectCandidate(ctx, b, err)
		}
		return false
	}
	ready, err := b.ReadCandidate(ctx, wire.Ready, wire.Reject)
	if err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	if ready.Kind == wire.Reject && ready.Reason == session.CursorMismatch {
		return false
	}
	if ready.Kind != wire.Ready || ready.Epoch != reply.Epoch || ready.Ack != reply.TxTried {
		s.rejectCandidate(ctx, b, session.ProtocolError)
		return false
	}
	if err := s.sessions.beginResumeReadyOK(ctx, attempt); err != nil {
		s.rejectCandidate(ctx, b, err)
		return false
	}
	ok := wire.Control{Kind: wire.ReadyOK, Epoch: reply.Epoch, Ack: req.TxTried}
	if err := b.WriteControl(ctx, ok); err != nil {
		return false
	}
	// 对端可能已经开始收发活动帧，此后不能再发送 REJECT。
	return s.sessions.commitResume(attempt, b, finishHandshake) == nil
}

// resumeAttempt 记录本次恢复的归属和到期处理。只有会话注册表访问 entry。
type resumeAttempt struct {
	entry          *entry
	cancel         context.CancelFunc       // 会话过期或移除时中断尚未结束的握手
	prepared       *protocol.PreparedResume // 预留时取得握手游标和补发引用
	writingReadyOK bool                     // 开始写 READY_OK 后，宽限期到期也要等待写入结果
	expired        bool                     // 写 READY_OK 时原离线宽限期已过，写失败时立即回收
}

// reserveResume 核对令牌、通信参数和游标后预留恢复绑定。
func (r *sessionRegistry) reserveResume(ctx context.Context, cancel context.CancelFunc, offer protocol.Offer, req wire.Control) (*resumeAttempt, wire.Control, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.totals.ResumeAttempts++
	r.reconcile(time.Now())
	if r.stopping {
		return nil, wire.Control{}, session.Shutdown
	}
	if err := ctx.Err(); err != nil {
		return nil, wire.Control{}, err
	}
	e := r.shard(req.SID)[req.SID]
	// ReserveResume 会隔离当前链路，禁用恢复时要先拒绝接管请求。
	if e == nil || r.limits.GracePeriod == 0 {
		return nil, wire.Control{}, session.SessionGone
	}
	if !e.digest.Matches(req.Token) {
		return nil, wire.Control{}, session.AuthDenied
	}
	if err := e.offer.CheckResume(offer); err != nil {
		return nil, wire.Control{}, err
	}
	if e.engine.State() == session.StateOpening || e.resuming != nil {
		return nil, wire.Control{}, session.Busy
	}
	peer := protocol.Cursors{Rx: req.Ack, TxAck: req.TxAck, TxTried: req.TxTried}
	epoch := e.epoch + 1
	prepared, err := e.engine.ReserveResume(epoch, peer)
	if err != nil {
		return nil, wire.Control{}, err
	}
	e.epoch = epoch
	attempt := &resumeAttempt{entry: e, cancel: cancel, prepared: prepared}
	e.resuming = attempt
	r.reconcile(time.Now()) // 接管活动链路时开始计算新的宽限期
	if e.resuming != attempt {
		return nil, wire.Control{}, session.SessionGone
	}
	cur := prepared.Local
	return attempt, wire.Control{Kind: wire.ResumeOK, Epoch: epoch, Ack: cur.Rx, TxAck: cur.TxAck, TxTried: cur.TxTried}, nil
}

// abortResume 统计所有失败，包括预留前的拒绝。只有当前预留的持有者可以释放它。
func (r *sessionRegistry) abortResume(a *resumeAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.totals.ResumeFailures++
	if a == nil || a.entry.resuming != a {
		return
	}
	e := a.entry
	e.resuming = nil
	if a.expired {
		e.engine.Stop(session.SessionGone)
	}
	r.reconcile(time.Now())
}

// beginResumeReadyOK 在写 READY_OK 前复核到期时间、候选归属和待首发消息。
// 写应答期间仍由该候选独占会话，握手超时限制网络写入时间。
func (r *sessionRegistry) beginResumeReadyOK(ctx context.Context, a *resumeAttempt) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconcile(time.Now())
	e := a.entry
	if r.stopping {
		return session.Shutdown
	}
	if e.resuming != a {
		return session.SessionGone
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.prepared.CheckReady(); err != nil {
		return err
	}
	a.writingReadyOK = true
	return nil
}

// commitResume 在 READY_OK 写成功后接管链路，停服和业务关闭仍可终止会话。
func (r *sessionRegistry) commitResume(a *resumeAttempt, link *protocol.Binding, finishHandshake func()) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := a.entry
	if r.stopping {
		return session.Shutdown
	}
	if e.resuming != a {
		return session.SessionGone
	}
	if err := a.prepared.Commit(link); err != nil {
		return err
	}
	e.resuming = nil
	r.removeOffline(e)
	r.totals.ResumeSuccesses++
	finishHandshake()
	return nil
}
