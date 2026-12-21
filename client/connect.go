package client

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
)

// logicalSession 保存客户端从首次拨号到历次恢复的状态。
// 关闭 ready 表示 Connect 结果已就绪，关闭 done 表示清理已完成。
type logicalSession struct {
	cancel      context.CancelFunc // 只取消首次建连，会话交付前清空
	ready, done chan struct{}
	result      session.Session
	err         error

	security secure.ClientPolicy // 本次会话的所有重试共用同一套安全策略

	// 首次绑定提交前，OPEN_OK 返回的是临时会话 ID。
	offer    protocol.Offer       // 首次握手确定的参数，重连时在提交令牌前核对
	engine   *protocol.Engine     // 收到 OPEN_OK 后创建，后续重连复用
	token    [32]byte             // 服务端签发的恢复令牌，会话结束时清零
	epoch    uint64               // 已收到的最新绑定代次，下一次 RESUME_OK 必须更大
	events   *protocol.Dispatcher // 同一会话跨链路共用的事件分派器
	notified <-chan struct{}      // 引擎首次绑定成功的信号，早于向 Connect 调用方交付会话
	base     time.Duration        // 下次退避的时间基准，实际等待时间带随机偏移
}

// Connect 等待首次握手完成，并发调用共享同一个会话。
// 首次调用的 ctx 限制握手时长，其他调用方可独立取消各自的等待。
// 会话结束后，再次调用 Connect 会在原端点创建新会话。
// 应用登录由调用方另行处理。Connect 可能在 OnOpen 执行前返回。
func (c *Client) Connect(ctx context.Context) (session.Session, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, net.ErrClosed
		}
		if c.driver == nil {
			c.mu.Unlock()
			return nil, errors.New("client: call New before Connect")
		}
		var discard context.CancelFunc
		if c.current == nil {
			// WithCancel 可能通过父上下文回调客户端。返回后需重新检查
			// 客户端是否已关闭，以及其他 Connect 调用是否已开始建连。
			c.mu.Unlock()
			initial, cancel := context.WithCancel(ctx)
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				cancel()
				return nil, net.ErrClosed
			}
			if c.current == nil {
				l := &logicalSession{security: c.security, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}), base: c.policy.Initial}
				c.current = l
				c.mu.Unlock()
				return c.start(initial, l)
			}
			discard = cancel
		}
		l := c.current
		closed := l.result != nil && l.engine.State() == session.StateClosed
		c.mu.Unlock()
		if discard != nil {
			discard()
		}
		if closed {
			select {
			case <-l.done:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		select {
		case <-l.ready:
			return l.result, l.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// start 由首个 Connect 调用方执行。首次绑定成功后向所有等待者交付同一个会话，
// 再由独立协程处理业务回调和断线恢复。
func (c *Client) start(ctx context.Context, l *logicalSession) (session.Session, error) {
	err := c.dialWithRetry(ctx, l, false)
	// READY_OK 丢失时，无法确定服务端是否已提交绑定。只有在首次 Connect 期间
	// 收到服务端对 RESUME 的明确拒绝（SessionGone），才能重新发起 OPEN。
	for err == errResumeGone {
		l.engine.Stop(session.SessionGone)
		l.events.Discard()
		c.mu.Lock()
		l.engine, l.events, l.notified = nil, nil, nil
		l.offer, l.token, l.epoch = protocol.Offer{}, [32]byte{}, 0
		c.mu.Unlock()
		// 沿用首次调用的上下文、已固定的网关公钥和退避进度。
		// 上一轮拨号结束后，被拒绝的 SID 对应的宽限期不再适用。
		err = c.dialWithRetry(ctx, l, true)
	}
	if err == nil {
		select {
		case <-l.notified:
		case <-ctx.Done():
		}
	}
	c.mu.Lock()
	switch {
	case c.closed:
		err = net.ErrClosed
	case ctx.Err() != nil:
		err = ctx.Err()
	case err == nil:
		if status := l.engine.Status(); status.State == session.StateClosed {
			err = status.Reason
		}
	}
	cancel := l.cancel
	l.cancel = nil
	if err == nil {
		l.result = l.engine.Session()
		close(l.ready)
		go l.events.Run(l.result, c.handler)
		go c.maintain(l)
	}
	c.mu.Unlock()
	cancel()
	if err != nil {
		c.finish(l, err)
	}
	return l.result, err
}

// maintain 跟踪已交付会话的状态。短时间内再次断线时沿用原退避进度，
// 链路稳定后再断线则立即重拨。重连受会话生命周期约束。
func (c *Client) maintain(l *logicalSession) {
	for {
		status := l.engine.Status()
		switch status.State {
		case session.StateClosed:
			c.finish(l, status.Reason)
			return
		case session.StateActive, session.StateRecovering:
			<-status.Changed
		default:
			short := status.Offline.Sub(status.ActiveSince) < c.policy.StableAfter
			if !short {
				l.base = c.policy.Initial
			}
			if err := c.dialWithRetry(l.engine.Lifetime(), l, short); err != nil {
				c.finish(l, err)
				return
			}
		}
	}
}

// finish 回收会话并合并累计统计。首次建连失败时还需通知等待 Connect 结果的调用方。
func (c *Client) finish(l *logicalSession, err error) {
	if l.engine != nil {
		var reason session.Reason
		if !errors.As(err, &reason) {
			reason = session.Normal
		}
		l.engine.End(context.Background(), reason)
		if l.result == nil {
			l.events.Discard()
		}
		l.token = [32]byte{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.engine != nil {
		s := l.engine.Stats()
		c.totals.Retransmits += s.Retransmits
		c.totals.Duplicates += s.Duplicates
	}
	c.current = nil
	if l.result == nil {
		l.err = err
		close(l.ready)
	}
	close(l.done)
}

// Close 永久关闭客户端。若 Connect 尚未完成，则取消建连。
// 若会话已交付，则先排空发送队列，再等待恢复循环退出。
// 断线或恢复期间若 Session.Close 返回 ErrWouldBlock，Close 会立即返回该错误，
// 客户端在后台沿用 ctx 完成关闭。
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	l := c.current
	if l == nil {
		c.mu.Unlock()
		return nil
	}
	cancel, result := l.cancel, l.result
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if result != nil {
		drainErr := result.Close(ctx)
		if drainErr == session.ErrWouldBlock {
			// 需要调用方先返回，补发才能完成，随后才能排空发送队列。
			return drainErr
		}
		joinErr := l.engine.WaitForClose(ctx, l.done)
		if drainErr != nil {
			return drainErr
		}
		return joinErr
	}
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats 返回客户端快照，合并当前会话尚未计入累计值的补发和重复帧计数。
func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.totals
	if l := c.current; l != nil && l.engine != nil {
		live := l.engine.Stats()
		s.Retransmits += live.Retransmits
		s.Duplicates += live.Duplicates
		s.SendBufBytes = live.SendBufBytes
		s.RecvBufBytes = live.RecvBufBytes
		s.RTT = live.RTT
	}
	return s
}
