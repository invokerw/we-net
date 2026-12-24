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

// Run 从首次绑定链路起负责消费业务接收队列，直到逻辑会话结束。
func (d *Dispatcher) Run(s session.Session, h session.EventHandler) {
	e := d.engine
	<-d.started
	ctx := e.Lifetime()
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
		if err := h.OnMessage(ctx, s, msg.Payload); err != nil {
			e.mu.Lock()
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
