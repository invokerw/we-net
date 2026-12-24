package protocol

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol/wire"
	"github.com/invokerw/we-net/session"
)

// ActiveLink 在 READY 交换完成后传输已校验的帧。每个绑定各有一个读协程和一个写协程。
// Close 必须能同时中断两个方向的 I/O。
type ActiveLink interface {
	ReadActive(context.Context, *wire.DataCodec) (ActiveFrame, error)
	WriteData(context.Context, wire.DataBody, uint64, uint64) error
	WriteControl(context.Context, wire.Control) error
	Close() error
}

var _ ActiveLink = (*Binding)(nil)

// Engine 管理本端收发两个方向的有序消息流。
// 消息入队、确认和链路绑定变更都在同一把互斥锁下提交。
type Engine struct {
	mu sync.Mutex

	// 基础信息
	id         session.ID      // 逻辑会话标识，换链后保持不变
	appContext any             // 业务层通过 SetContext 保存的值，跨重连保留
	codec      *wire.DataCodec // 首次握手确定的双向编解码参数
	logger     *slog.Logger

	// 生命周期
	state       session.State
	reason      session.Reason // 会话最终关闭原因
	lifecycle   lifecycle      // 管理会话上下文、上线时间、离线时间和状态变更通知
	drainReason session.Reason // 正在排空发送队列的原因，此时禁止新的发送

	// 物理链路管理
	epoch   uint64         // 最近一次预留的绑定代次，隔离过期握手
	active  *activeBinding // 只有当前绑定可以提交读写结果
	running int            // 尚未退出的绑定数，包括已解绑但仍在完成 I/O 的旧链路
	idle    notification   // running 降至 0 时唤醒所有等待关闭的调用方

	// 事件通知
	events  *Dispatcher // 按序向业务层分派本会话的链路事件
	changes *Changes    // 向注册表报告状态变化，单会话客户端可留空

	// 双向消息缓冲
	tx          sendBuffer   // 按入队顺序滚动的 DATA 历史
	tried       uint64       // 已尝试写出的最大序号，补发期间保持不变
	ack         uint64       // 对端实际确认的最大序号，历史覆盖不推进确认
	sendLimit   int          // 等待首次写出的消息数上限
	sendChanged notification // 待发空位或绑定发生变化
	rx          recvBuffer   // 接收队列及本端入队进度

	stats session.Stats // 累计计数，生成快照时再补入当前队列和链路数据
}

// NewEngine 创建处于 StateOpening 的会话，按本端限制分配队列，首次绑定提交后启动链路读写。
func NewEngine(id session.ID, limits session.Limits, codec *wire.DataCodec) (*Engine, error) {
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if codec == nil {
		return nil, session.Incompatible
	}
	return &Engine{
		id: id, codec: codec, state: session.StateOpening, logger: slog.Default(),
		tx: newSendBuffer(limits), sendLimit: limits.SendMessages,
		rx: newRecvBuffer(limits),
	}, nil
}

var errNilActiveLink = errors.New("protocol: nil active link")

// CommitOpen 只接受尚未离线的新会话。首次 READY 交换的代次固定为 1。
func (e *Engine) CommitOpen(link ActiveLink) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if link == nil {
		return errNilActiveLink
	}
	if e.state == session.StateClosed {
		return e.reason
	}
	if e.state != session.StateOpening {
		return session.ProtocolError
	}
	// 引擎允许绑定前排队，但不能跳过已被覆盖的待首发消息。
	if e.tx.floor != 0 {
		return session.CursorMismatch
	}
	e.epoch = 1
	e.activateLocked(link)
	return nil
}

// activateLocked 只安装已通过校验的链路，在持有 e.mu 时交付待首发消息。
func (e *Engine) activateLocked(link ActiveLink) {
	b := newActiveBinding(e, link)
	e.active = b
	e.running++
	b.queueRange(e.tried, e.tx.last)
	e.transition(session.StateActive, nil)
	go b.run()
}

// SetLogger 在首次绑定链路前设置本端的诊断日志记录器。
func (e *Engine) SetLogger(logger *slog.Logger) {
	if logger != nil {
		e.mu.Lock()
		e.logger = logger
		e.mu.Unlock()
	}
}

func (e *Engine) ID() session.ID { return e.id }
func (e *Engine) State() session.State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

// Stats 返回当前逻辑会话的统计快照。
func (e *Engine) Stats() session.Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.stats
	s.State, s.CloseReason, s.Enqueued = e.state, e.reason, e.tx.last
	s.Acked, s.Received = e.ack, e.rx.received
	s.SendBufBytes, s.RecvBufBytes = e.tx.bytes, e.rx.bytes
	if e.state != session.StateClosed {
		s.Inflight = e.tried - e.ack
	}
	if e.active != nil {
		s.RTT = e.active.probe.srtt
		s.SendBufBytes += e.active.queueOnlyBytes
	}
	return s
}

// acknowledge 在会话锁内推进累计确认，发送历史只随入队滚动。
func (e *Engine) acknowledge(ack uint64) {
	e.ack = max(e.ack, ack)
}

// Detach 先隔离当前绑定的读写协程和定时器，再中断 I/O。
// 首次握手结果不确定时也进入离线状态。重复调用不会重置离线时间。
func (e *Engine) Detach() {
	e.mu.Lock()
	b := e.active
	if b != nil {
		e.unbind(b, net.ErrClosed)
	} else if e.state == session.StateOpening {
		e.detach(net.ErrClosed)
	}
	e.mu.Unlock()
	if b != nil {
		b.stop()
	}
}

// unbind 在持有 e.mu 时解除当前绑定。旧链路迟到的错误不能使新链路下线。
func (e *Engine) unbind(b *activeBinding, cause error) {
	if e.active == b {
		e.active = nil
		// 全部消息已确认时无需为关闭而重连。停服期间即使有未确认消息也不恢复。
		if e.drainReason == session.Shutdown || (e.drainReason == session.Normal && e.ack == e.tx.last) {
			e.terminate(e.drainReason)
		} else if e.state != session.StateClosed {
			e.detach(cause)
		}
	}
}

// disconnect 先在锁内解除绑定，再在锁外取消读写并关闭底层链路。
func (e *Engine) disconnect(b *activeBinding, cause error) {
	e.mu.Lock()
	e.unbind(b, cause)
	e.mu.Unlock()
	b.stop()
}

// terminate 立即唤醒等待中的业务调用方。写协程和定时器独立于业务队列，
// 在限定时间内尽力完成 CLOSE 交换。
func (e *Engine) terminate(reason session.Reason) {
	e.finish(reason, false)
}

// 对端正常关闭时，CLOSE 在同一链路的最后一帧 DATA 之后到达。
// 保留接收队列中的积压消息，直到业务回调处理完毕。
func (e *Engine) finish(reason session.Reason, deliverReceived bool) {
	if e.state == session.StateClosed {
		return
	}
	e.reason = reason
	e.transition(session.StateClosed, reason)
	e.tx.discard()
	if !deliverReceived || e.rx.queued == 0 {
		e.rx.discard()
	}
	e.sendChanged.wake()
	e.rx.changed.wake()
	if b := e.active; b != nil {
		b.unbindAt = time.Now().Add(closeGrace)
		b.queueOnlyBytes = 0
		b.wake()
	}
}

// Close 在直接关闭引擎时也会释放接收队列中未读取的 DATA。
func (e *Engine) Close(ctx context.Context) error {
	err := e.End(ctx, session.Normal)
	e.ReleaseReceived()
	return err
}

// End 结束逻辑会话，等待当前和已解绑的链路协程全部退出。
// 若等待被中断，则主动断开关闭时的活动链路，并返回等待错误。
func (e *Engine) End(ctx context.Context, reason session.Reason) error {
	e.mu.Lock()
	if reason == session.Normal && e.drainReason == session.Shutdown {
		reason = session.Shutdown
	}
	e.terminate(reason)
	if e.running == 0 {
		e.mu.Unlock()
		return nil
	}
	b, idle := e.active, e.idle.watch()
	e.mu.Unlock()
	err := e.WaitForClose(ctx, idle)
	if err != nil && b != nil {
		e.disconnect(b, err)
	}
	return err
}
