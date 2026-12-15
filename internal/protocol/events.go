package protocol

import "github.com/invokerw/we-net/session"

type linkEvent struct {
	state session.State
	cause error
}

// Dispatcher follows one logical session across link changes. The endpoint
// starts Run once it publishes the first binding, or calls Discard on failure.
type Dispatcher struct {
	engine                          *Engine
	started                         chan struct{}
	session                         session.Session
	handler                         session.EventHandler // published by closing handlerReady
	handlerReady, notificationsDone chan struct{}

	// Protected by Engine.mu. Only one goroutine drains the ordered events.
	activeOnce, reconnecting bool
	queue                    []linkEvent
	dispatching              bool
}

// Subscribe installs the event stream before the first binding. Changes is
// optional for endpoints that manage only one session.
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

func (d *Dispatcher) Started() <-chan struct{} { return d.started }

// publish runs under Engine.mu. A lost initial READY_OK can make RESUME
// the first binding. Only a subsequent recovery has a completion callback.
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

func (d *Dispatcher) dispatch() {
	// OnOpen can still be initializing the application's session context.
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
