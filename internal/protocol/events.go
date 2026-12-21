package protocol

import "github.com/invokerw/we-net/session"

type linkEvent struct {
	state session.State
	cause error
}

// Dispatcher 在逻辑会话更换链路后继续分派事件。
// 本端在首次绑定成功并对外发布后启动 Run，失败时调用 Discard。
type Dispatcher struct {
	engine                          *Engine
	started                         chan struct{} // 首次绑定提交后关闭，允许交付会话
	session                         session.Session
	handler                         session.EventHandler // 关闭 handlerReady 后，其他协程即可使用该处理器
	handlerReady, notificationsDone chan struct{}        // 分别标记处理器已就绪、链路通知已全部结束

	// 以下字段由 Engine.mu 保护。同一时间只有一个协程按序分派事件。
	activeOnce, reconnecting bool        // 是否已有首次绑定、是否正在等待本轮恢复完成
	queue                    []linkEvent // 尚未分派的链路事件，按状态变更顺序排列
	dispatching              bool        // 已有协程负责消费队列，避免并发分派
}

// Subscribe 在首次绑定链路前订阅事件。只管理一个会话时，changes 可以为 nil。
func (e *Engine) Subscribe(changes *Changes) *Dispatcher {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.changes = changes
	e.events = &Dispatcher{
		engine: e, started: make(chan struct{}),
		handlerReady: make(chan struct{}), notificationsDone: make(chan struct{}),
	}
	return e.events
}

// Started 在首次进入 Active 或 Recovering 时关闭，此时 OnOpen 可能尚未执行。
func (d *Dispatcher) Started() <-chan struct{} { return d.started }

// publish 在持有 Engine.mu 时执行。若首次 READY_OK 丢失，首次绑定可能通过 RESUME 完成。
// 只有后续恢复成功时才触发 OnResumeComplete。
func (d *Dispatcher) publish(from, to session.State, cause error) {
	switch to {
	case session.StateActive, session.StateRecovering:
		if !d.activeOnce {
			d.activeOnce = true
			close(d.started)
			return
		}
		if to == session.StateActive && !d.reconnecting {
			return
		}
		d.reconnecting = to == session.StateRecovering
	case session.StateDetached:
		if from != session.StateActive && from != session.StateRecovering {
			return
		}
		d.reconnecting = false
	case session.StateClosed:
		if !d.dispatching {
			close(d.notificationsDone)
			return
		}
	default:
		return
	}
	d.queue = append(d.queue, linkEvent{to, cause})
	if !d.dispatching {
		d.dispatching = true
		go d.dispatch()
	}
}

// dispatch 在锁内取走一批事件，在锁外依次调用业务回调。
// 处理到关闭事件后通知 Run，使 OnClose 排在所有链路通知之后。
func (d *Dispatcher) dispatch() {
	// OnOpen 可能还在初始化会话的业务上下文。
	<-d.handlerReady
	for {
		d.engine.mu.Lock()
		batch := d.queue
		d.queue = nil
		if len(batch) == 0 {
			d.dispatching = false
			d.engine.mu.Unlock()
			return
		}
		d.engine.mu.Unlock()
		for _, ev := range batch {
			switch ev.state {
			case session.StateDetached:
				d.handler.OnDisconnect(d.session, ev.cause)
			case session.StateRecovering:
				d.handler.OnReconnect(d.session)
			case session.StateActive:
				d.handler.OnResumeComplete(d.session)
			case session.StateClosed:
				close(d.notificationsDone)
				return
			}
		}
	}
}
