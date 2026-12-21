package protocol

import (
	"context"

	"github.com/invokerw/we-net/session"
)

// 更换链路后，业务层仍使用同一个会话句柄。
// 事件处理器和 Connect 调用方只能访问该句柄的方法和可选接口。
type applicationSession struct{ engine *Engine }

// Handle 提供业务层可用的接口，隐藏底层协议引擎。
type Handle interface {
	session.Session
	session.BatchSender
	session.Diagnostics
}

// Session 返回绑定到逻辑会话的业务句柄，底层链路更换后仍可继续使用。
func (e *Engine) Session() Handle { return applicationSession{e} }

func (s applicationSession) ID() session.ID { return s.engine.ID() }

func (s applicationSession) Context() any {
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	return s.engine.appContext
}

func (s applicationSession) SetContext(value any) {
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	s.engine.appContext = value
}

func (s applicationSession) Send(ctx context.Context, payload []byte) error {
	_, err := s.engine.Send(ctx, payload)
	return err
}

func (s applicationSession) TrySend(payload []byte) error {
	_, err := s.engine.TrySend(payload)
	return err
}

func (s applicationSession) SendBatch(ctx context.Context, payloads [][]byte) error {
	_, err := s.engine.SendBatch(ctx, payloads)
	return err
}

// Stats 在读取确认进度的同时订阅下一次变化，避免漏掉并发到达的 ACK。
func (s applicationSession) Stats() session.Stats {
	e := s.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	stats := e.statsLocked()
	if e.state != session.StateClosed {
		stats.AckChanged = e.tx.ackChanged.watch()
	}
	return stats
}

// Close 在锁内停止接收新消息并固定排空目标。若排空依赖当前回调返回，
// 则把等待交给后台协程，让回调可以先结束。
func (s applicationSession) Close(ctx context.Context) error {
	e := s.engine
	fromHandler := ctx.Value(handlerSessionKey{}) == e
	_, bounded := ctx.Deadline()
	e.mu.Lock()
	first := e.drainReason == 0
	if first {
		e.drainReason = session.Normal
		e.tx.changed.wake()
	}
	last := e.tx.last
	// 回调可能改用 context.Background()。还有消息待处理或补发尚未完成时，
	// 要避免无限期等待回调返回。
	mayYield := fromHandler || (!bounded && (e.rx.handled < e.rx.received || e.replayPending))
	e.mu.Unlock()

	err := s.drain(ctx, last, mayYield)
	if err == session.ErrWouldBlock && first {
		// 只有首个调用方可以把排空任务交给后台协程。
		// 此后即使链路多次更换，该协程也能继续等待。
		go s.drain(ctx, last, false)
	}
	return err
}

// drain 等待目标序号获确认。除 ErrWouldBlock 外，即使等待失败也要关闭会话，
// 并优先向调用方返回等待 ACK 时的错误。
func (s applicationSession) drain(ctx context.Context, last uint64, mayYield bool) error {
	e := s.engine
	var err error
	if last > 0 {
		err = e.waitAck(ctx, last, mayYield)
		if err == session.ErrWouldBlock {
			return err
		}
	}
	closeErr := e.End(ctx, session.Normal)
	if err != nil {
		return err
	}
	return closeErr
}
