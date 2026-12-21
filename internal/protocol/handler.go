package protocol

import (
	"context"
	"errors"
	"reflect"

	"github.com/invokerw/we-net/session"
)

// IsNilHandler 也能识别传给端点构造函数的带类型的 nil 值。
func IsNilHandler(h session.EventHandler) bool {
	v := reflect.ValueOf(h)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// 通过回调上下文及其子上下文，判断排空队列时是否可能等待当前 OnMessage 自身返回。
// 更换链路后继续使用同一个上下文。
type handlerSessionKey struct{}

// Run 从首次绑定链路起负责消费业务接收队列，直到逻辑会话结束。
func (d *Dispatcher) Run(s session.Session, h session.EventHandler) {
	e := d.engine
	<-d.started
	ctx := context.WithValue(e.Lifetime(), handlerSessionKey{}, e)
	h.OnOpen(ctx, s)
	d.session, d.handler = s, h
	close(d.handlerReady)
	var cause error
	for {
		// 从接收队列获取协议层的关闭原因。关闭会话时另行取消会话上下文，
		// 以便中断正在执行的 OnMessage。
		msg, err := e.Recv(context.Background())
		if err != nil {
			if err != session.Normal {
				cause = err
			}
			break
		}
		err = h.OnMessage(ctx, s, msg.Payload)
		e.mu.Lock()
		if err != nil {
			if e.state != session.StateClosed {
				e.terminate(session.Normal)
				cause = err
			} else if e.reason != session.Normal {
				cause = e.reason
			} else if !errors.Is(err, context.Canceled) && !errors.Is(err, session.Normal) {
				cause = err
			}
			e.mu.Unlock()
			break
		}
		// 更换链路时，已入队的消息可能仍在处理。
		// 因此要在整个逻辑会话内持续记录已成功处理到的序号。
		e.rx.handled = msg.Seq
		if b := e.active; e.state == session.StateRecovering && e.rx.handled == b.peerReplayEnd {
			wake(b.writer)
		}
		e.mu.Unlock()
	}
	e.ReleaseReceived()
	<-d.notificationsDone
	d.handler, d.session = nil, nil
	h.OnClose(s, cause)
}

// Discard 在会话交付给业务层前就已关闭时，释放该会话的事件和数据。
func (d *Dispatcher) Discard() {
	d.handler = session.BuiltinHandler{}
	close(d.handlerReady)
	d.engine.ReleaseReceived()
}
