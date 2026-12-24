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

func (s applicationSession) Stats() session.Stats { return s.engine.Stats() }

// Close 固定排空目标。握手只等待 DATA 入队，业务回调也可以直接等待关闭。
func (s applicationSession) Close(ctx context.Context) error {
	e := s.engine
	e.mu.Lock()
	if e.drainReason == 0 {
		e.beginDrain(session.Normal)
	}
	last := e.tx.last
	e.mu.Unlock()
	err := e.waitDrain(ctx, last)
	closeErr := e.End(ctx, session.Normal)
	if err != nil {
		return err
	}
	return closeErr
}
